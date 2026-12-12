#include "gateway.hpp"

#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <sstream>

namespace pg {
namespace {

constexpr std::size_t kReadChunk = 64 * 1024;
constexpr std::size_t kClientHighWater = 1 << 20;  // pause upstream reads above 1 MiB pending
constexpr int kEpollBatch = 256;

uint32_t kClientEvents = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;
uint32_t kUpstreamEvents = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;

long ms_between(std::chrono::steady_clock::time_point a, std::chrono::steady_clock::time_point b) {
    return static_cast<long>(std::chrono::duration_cast<std::chrono::milliseconds>(b - a).count());
}

std::string json_escape(std::string_view s) {
    std::string o;
    o.reserve(s.size() + 8);
    for (char c : s) {
        switch (c) {
            case '"': o += "\\\""; break;
            case '\\': o += "\\\\"; break;
            case '\n': o += "\\n"; break;
            case '\r': o += "\\r"; break;
            case '\t': o += "\\t"; break;
            default:
                if (static_cast<unsigned char>(c) < 0x20) {
                    char buf[8];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", c);
                    o += buf;
                } else {
                    o += c;
                }
        }
    }
    return o;
}

std::string error_json(std::string_view type, std::string_view msg) {
    return std::string("{\"error\":{\"type\":\"") + std::string(type) + "\",\"message\":\"" + json_escape(msg) + "\"}}";
}

}  // namespace

Gateway::Gateway(Config cfg) : cfg_(std::move(cfg)) {}

Gateway::~Gateway() {
    for (auto& [id, s] : sessions_) {
        if (s->cfd >= 0) ::close(s->cfd);
        if (s->ufd >= 0) ::close(s->ufd);
    }
    if (lfd_ >= 0) ::close(lfd_);
    if (epfd_ >= 0) ::close(epfd_);
}

bool Gateway::init(std::string& err) {
    if (cfg_.upstreams.empty()) {
        err = "at least one --upstream is required";
        return false;
    }
    policy_ = make_policy(cfg_.policy);
    if (!policy_) {
        err = "unknown policy: " + cfg_.policy;
        return false;
    }
    for (const auto& u : cfg_.upstreams) {
        Upstream up;
        up.name = u;
        if (!net::split_host_port(u, up.host, up.port)) {
            err = "bad upstream (want host:port): " + u;
            return false;
        }
        net::Endpoint ep;
        if (!net::resolve(up.host, up.port, ep, err)) {
            err = "resolve " + u + ": " + err;
            return false;
        }
        ups_.push_back(std::move(up));
        endpoints_.push_back(ep);
    }

    epfd_ = ::epoll_create1(EPOLL_CLOEXEC);
    if (epfd_ < 0) {
        err = std::string("epoll_create1: ") + std::strerror(errno);
        return false;
    }
    lfd_ = net::listen_tcp(cfg_.listen_host, cfg_.listen_port, err);
    if (lfd_ < 0) return false;
    sockaddr_storage ss{};
    socklen_t len = sizeof(ss);
    ::getsockname(lfd_, reinterpret_cast<sockaddr*>(&ss), &len);
    bound_port_ = ntohs(ss.ss_family == AF_INET ? reinterpret_cast<sockaddr_in*>(&ss)->sin_port
                                                : reinterpret_cast<sockaddr_in6*>(&ss)->sin6_port);
    epoll_event ev{};
    ev.events = EPOLLIN | EPOLLET;
    ev.data.ptr = &listener_handle_;
    if (::epoll_ctl(epfd_, EPOLL_CTL_ADD, lfd_, &ev) < 0) {
        err = std::string("epoll_ctl(listener): ") + std::strerror(errno);
        return false;
    }
    return true;
}

int Gateway::run() {
    std::fprintf(stderr, "prefixgate listening on %s:%u, policy=%s, upstreams=%zu\n", cfg_.listen_host.c_str(),
                 bound_port_, std::string(policy_->name()).c_str(), ups_.size());
    epoll_event events[kEpollBatch];
    auto last_sweep = Clock::now();
    while (running_) {
        int n = ::epoll_wait(epfd_, events, kEpollBatch, 100);
        if (n < 0) {
            if (errno == EINTR) continue;
            std::perror("epoll_wait");
            return 1;
        }
        for (int i = 0; i < n; ++i) {
            auto* h = static_cast<Handle*>(events[i].data.ptr);
            switch (h->kind) {
                case Kind::kListener: on_accept(); break;
                case Kind::kClient:
                    if (!h->session->dead) on_client(h->session, events[i].events);
                    break;
                case Kind::kUpstream:
                    if (!h->session->dead) on_upstream(h->session, events[i].events);
                    break;
            }
        }
        graveyard_.clear();  // safe: no epoll event of this batch still points at these
        auto now = Clock::now();
        if (ms_between(last_sweep, now) >= 100) {
            sweep_timeouts();
            graveyard_.clear();
            last_sweep = now;
        }
    }
    std::fprintf(stderr, "prefixgate shutting down (%zu open sessions)\n", sessions_.size());
    return 0;
}

// ---------------------------------------------------------------- accept / client side

void Gateway::on_accept() {
    for (;;) {
        int fd = ::accept4(lfd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) return;
            if (errno == EINTR || errno == ECONNABORTED) continue;
            std::perror("accept4");
            return;
        }
        net::set_nodelay(fd);
        auto s = std::make_unique<Session>();
        s->id = next_id_++;
        s->cfd = fd;
        s->client_handle.session = s.get();
        s->upstream_handle.session = s.get();
        s->client_ip = net::peer_ip(fd);
        s->started = s->last_activity = Clock::now();
        epoll_event ev{};
        ev.events = kClientEvents;
        ev.data.ptr = &s->client_handle;
        if (::epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
            ::close(fd);
            continue;
        }
        sessions_.emplace(s->id, std::move(s));
    }
}

void Gateway::on_client(Session* s, uint32_t events) {
    if (events & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR)) {
        read_client(s);
        if (s->dead) return;
    }
    if (events & EPOLLOUT) flush_client(s);
}

void Gateway::read_client(Session* s) {
    char buf[kReadChunk];
    for (;;) {
        ssize_t n = ::recv(s->cfd, buf, sizeof(buf), 0);
        if (n > 0) {
            s->last_activity = Clock::now();
            if (s->phase == Phase::kReadRequest) s->in.append(buf, static_cast<std::size_t>(n));
            // After the request is complete, extra bytes (pipelining) are ignored: one request per connection.
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
        if (n < 0 && errno == EINTR) continue;
        // Peer closed (n == 0) or reset the connection (ECONNRESET: it closed with unread data, so the
        // kernel sent RST). Before the request is complete this is just a dropped connection; after
        // dispatch it means the user cancelled, so we tear down the upstream too and free the model slot.
        if (s->phase == Phase::kConnecting || s->phase == Phase::kProxying) ++client_cancels_;
        close_session(s);
        return;
    }
    if (s->phase == Phase::kReadRequest) handle_request(s);
}

void Gateway::handle_request(Session* s) {
    auto r = http::parse_request(s->in, s->req);
    if (r.status == http::ParseStatus::kIncomplete) return;
    if (r.status == http::ParseStatus::kError) {
        respond_local(s, r.error_code, error_json("invalid_request", r.error));
        return;
    }
    ++requests_total_;
    s->in.clear();
    s->in.shrink_to_fit();
    auto rid = s->req.header("x-request-id");
    s->request_id = rid ? std::string(*rid) : ("pg-" + std::to_string(s->id));

    const auto& path = s->req.target;
    if (s->req.method == "GET" && (path == "/healthz" || path == "/metrics")) {
        respond_local(s, 200, path == "/healthz" ? std::string("{\"status\":\"ok\"}") : metrics_json());
        return;
    }
    dispatch(s);
}

void Gateway::respond_local(Session* s, int code, const std::string& json) {
    ++responses_local_;
    s->phase = Phase::kResponding;
    s->status_sent = code;
    s->to_client = http::make_json_response(code, json, {{"X-Request-Id", s->request_id.empty() ? "-" : s->request_id}});
    s->to_client_off = 0;
    s->close_after_flush = true;
    flush_client(s);
}

void Gateway::flush_client(Session* s) {
    while (s->to_client_off < s->to_client.size()) {
        ssize_t n = ::send(s->cfd, s->to_client.data() + s->to_client_off, s->to_client.size() - s->to_client_off,
                           MSG_NOSIGNAL);
        if (n > 0) {
            s->to_client_off += static_cast<std::size_t>(n);
            s->bytes_to_client += static_cast<uint64_t>(n);
            s->last_activity = Clock::now();
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;  // wait for EPOLLOUT
        if (n < 0 && errno == EINTR) continue;
        if (s->phase == Phase::kProxying) ++client_cancels_;
        close_session(s);  // EPIPE / ECONNRESET: client is gone
        return;
    }
    s->to_client.clear();
    s->to_client_off = 0;
    if (s->close_after_flush || (s->phase == Phase::kProxying && s->up_eof)) {
        close_session(s);
        return;
    }
    if (s->upstream_paused) {  // client caught up: resume draining the upstream
        s->upstream_paused = false;
        read_upstream(s);
    }
}

// ---------------------------------------------------------------- upstream side

void Gateway::dispatch(Session* s) {
    RouteContext ctx{s->req.method, s->req.target, s->req.body};
    int idx = policy_->pick(ctx, ups_);
    if (idx < 0) {
        ++upstream_errors_;
        respond_local(s, 503, error_json("no_upstream", "no healthy upstream available"));
        return;
    }
    s->upstream_idx = idx;
    Upstream& up = ups_[static_cast<std::size_t>(idx)];
    ++up.inflight;
    ++up.requests;

    std::string err;
    bool in_progress = false;
    int fd = net::connect_nonblocking(endpoints_[static_cast<std::size_t>(idx)], in_progress, err);
    if (fd < 0) {
        fail_upstream(s, 502, "connect to " + up.name + " failed: " + err);
        return;
    }
    s->ufd = fd;
    s->to_upstream = build_upstream_request(*s);
    s->to_upstream_off = 0;
    s->req.body.clear();
    s->req.body.shrink_to_fit();
    s->phase = Phase::kConnecting;
    s->last_activity = Clock::now();
    epoll_event ev{};
    ev.events = kUpstreamEvents;
    ev.data.ptr = &s->upstream_handle;
    if (::epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
        fail_upstream(s, 502, std::string("epoll_ctl(upstream): ") + std::strerror(errno));
        return;
    }
    if (!in_progress) upstream_connected(s);
}

std::string Gateway::build_upstream_request(const Session& s) const {
    const Upstream& up = ups_[static_cast<std::size_t>(s.upstream_idx)];
    std::string out;
    out.reserve(512 + s.req.body.size());
    out += s.req.method;
    out += ' ';
    out += s.req.target;
    out += " HTTP/1.1\r\nHost: ";
    out += up.name;
    out += "\r\n";
    for (const auto& h : s.req.headers) {
        if (http::is_hop_by_hop(h.name) || http::iequals(h.name, "host") || http::iequals(h.name, "content-length") ||
            http::iequals(h.name, "x-request-id"))
            continue;
        out += h.name;
        out += ": ";
        out += h.value;
        out += "\r\n";
    }
    out += "X-Request-Id: ";
    out += s.request_id;
    out += "\r\nX-Forwarded-For: ";
    out += s.client_ip;
    out += "\r\nContent-Length: ";
    out += std::to_string(s.req.body.size());
    out += "\r\nConnection: close\r\n\r\n";
    out += s.req.body;
    return out;
}

void Gateway::on_upstream(Session* s, uint32_t events) {
    if (s->phase == Phase::kConnecting) {
        if (events & (EPOLLOUT | EPOLLERR | EPOLLHUP)) {
            int soerr = 0;
            socklen_t len = sizeof(soerr);
            ::getsockopt(s->ufd, SOL_SOCKET, SO_ERROR, &soerr, &len);
            if (soerr != 0) {
                fail_upstream(s, 502,
                              "connect to " + ups_[static_cast<std::size_t>(s->upstream_idx)].name +
                                  " failed: " + std::strerror(soerr));
                return;
            }
            upstream_connected(s);
            if (s->dead) return;
        } else {
            return;
        }
    }
    if (events & EPOLLOUT) {
        flush_upstream(s);
        if (s->dead) return;
    }
    if (events & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR)) read_upstream(s);
}

void Gateway::upstream_connected(Session* s) {
    s->phase = Phase::kProxying;
    s->last_activity = Clock::now();
    flush_upstream(s);
}

void Gateway::flush_upstream(Session* s) {
    while (s->to_upstream_off < s->to_upstream.size()) {
        ssize_t n = ::send(s->ufd, s->to_upstream.data() + s->to_upstream_off,
                           s->to_upstream.size() - s->to_upstream_off, MSG_NOSIGNAL);
        if (n > 0) {
            s->to_upstream_off += static_cast<std::size_t>(n);
            s->last_activity = Clock::now();
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
        if (n < 0 && errno == EINTR) continue;
        fail_upstream(s, 502, std::string("write to upstream failed: ") + std::strerror(errno));
        return;
    }
    if (!s->to_upstream.empty()) {
        s->to_upstream.clear();
        s->to_upstream.shrink_to_fit();
    }
}

void Gateway::read_upstream(Session* s) {
    char buf[kReadChunk];
    for (;;) {
        if (s->to_client.size() - s->to_client_off > kClientHighWater) {
            s->upstream_paused = true;  // resume from flush_client once the client drains
            return;
        }
        ssize_t n = ::recv(s->ufd, buf, sizeof(buf), 0);
        if (n > 0) {
            s->last_activity = Clock::now();
            if (!s->got_first_byte) {
                s->got_first_byte = true;
                s->first_byte = s->last_activity;
            }
            std::string_view chunk(buf, static_cast<std::size_t>(n));
            if (!s->up_head_done) {
                s->up_head.append(chunk);
                auto end = http::find_header_end(s->up_head);
                if (end == std::string::npos) {
                    if (s->up_head.size() > http::kMaxHeaderBytes) {
                        fail_upstream(s, 502, "upstream response header too large");
                        return;
                    }
                    continue;
                }
                http::ResponseHead head;
                if (!http::parse_response_head(std::string_view(s->up_head).substr(0, end), head)) {
                    fail_upstream(s, 502, "malformed upstream response");
                    return;
                }
                s->up_head_done = true;
                s->up_status = head.status;
                s->status_sent = head.status;
                s->to_client += rewrite_response_head(*s, head);
                s->to_client.append(s->up_head, end, std::string::npos);
                s->up_head.clear();
                s->up_head.shrink_to_fit();
            } else {
                s->to_client.append(chunk);
            }
            flush_client(s);
            if (s->dead) return;
            continue;
        }
        if (n == 0) {
            s->up_eof = true;
            if (!s->up_head_done) {
                fail_upstream(s, 502, "upstream closed before sending a response");
                return;
            }
            flush_client(s);  // closes the session once everything is delivered
            return;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) return;
        if (errno == EINTR) continue;
        if (!s->up_head_done) {
            fail_upstream(s, 502, std::string("upstream read failed: ") + std::strerror(errno));
        } else {
            // Mid-stream failure: the status line is already out, so we can only cut the stream.
            ++upstream_errors_;
            ++ups_[static_cast<std::size_t>(s->upstream_idx)].failures;
            close_session(s);
        }
        return;
    }
}

std::string Gateway::rewrite_response_head(const Session& s, const http::ResponseHead& h) const {
    std::string out;
    out.reserve(256);
    out += "HTTP/1.1 ";
    out += std::to_string(h.status);
    out += ' ';
    out += h.reason.empty() ? http::status_reason(h.status) : h.reason;
    out += "\r\n";
    for (const auto& hd : h.headers) {
        // Transfer-Encoding stays: we relay the body bytes untouched, so chunk framing must be preserved.
        if (http::iequals(hd.name, "connection") || http::iequals(hd.name, "keep-alive") ||
            http::iequals(hd.name, "proxy-connection"))
            continue;
        out += hd.name;
        out += ": ";
        out += hd.value;
        out += "\r\n";
    }
    out += "X-PrefixGate-Upstream: ";
    out += ups_[static_cast<std::size_t>(s.upstream_idx)].name;
    out += "\r\nX-Request-Id: ";
    out += s.request_id;
    out += "\r\nConnection: close\r\n\r\n";
    return out;
}

void Gateway::fail_upstream(Session* s, int code, const std::string& why) {
    ++upstream_errors_;
    if (s->upstream_idx >= 0) ++ups_[static_cast<std::size_t>(s->upstream_idx)].failures;
    if (s->ufd >= 0) {
        ::epoll_ctl(epfd_, EPOLL_CTL_DEL, s->ufd, nullptr);
        ::close(s->ufd);
        s->ufd = -1;
    }
    if (s->bytes_to_client > 0 || s->up_head_done) {  // response already started: can only cut it
        close_session(s);
        return;
    }
    // Retries before the first byte belong to milestone 3 (needs idempotency keys to be safe).
    respond_local(s, code, error_json("upstream_error", why));
}

// ---------------------------------------------------------------- housekeeping

void Gateway::sweep_timeouts() {
    auto now = Clock::now();
    std::vector<Session*> expired_read, expired_connect, expired_idle;
    for (auto& [id, sp] : sessions_) {
        Session* s = sp.get();
        long idle = ms_between(s->last_activity, now);
        switch (s->phase) {
            case Phase::kReadRequest:
                if (idle > cfg_.request_read_timeout_ms) expired_read.push_back(s);
                break;
            case Phase::kConnecting:
                if (idle > cfg_.connect_timeout_ms) expired_connect.push_back(s);
                break;
            case Phase::kProxying:
                if (idle > cfg_.upstream_idle_timeout_ms) expired_idle.push_back(s);
                break;
            case Phase::kResponding:
                if (idle > cfg_.request_read_timeout_ms) expired_read.push_back(s);
                break;
        }
    }
    for (Session* s : expired_read) close_session(s);
    for (Session* s : expired_connect) fail_upstream(s, 504, "connect timeout");
    for (Session* s : expired_idle) fail_upstream(s, 504, "upstream idle timeout");
}

void Gateway::close_session(Session* s) {
    if (s->dead) return;
    s->dead = true;
    if (s->cfd >= 0) {
        ::epoll_ctl(epfd_, EPOLL_CTL_DEL, s->cfd, nullptr);
        ::close(s->cfd);
    }
    if (s->ufd >= 0) {
        ::epoll_ctl(epfd_, EPOLL_CTL_DEL, s->ufd, nullptr);
        ::close(s->ufd);
    }
    if (s->upstream_idx >= 0) {
        auto& up = ups_[static_cast<std::size_t>(s->upstream_idx)];
        if (up.inflight > 0) --up.inflight;
    }
    if (cfg_.access_log && !s->req.method.empty()) {
        auto now = Clock::now();
        long total = ms_between(s->started, now);
        long ttfb = s->got_first_byte ? ms_between(s->started, s->first_byte) : -1;
        std::fprintf(stderr, "%s %s %s -> %s status=%d bytes=%llu ttfb_ms=%ld total_ms=%ld\n", s->request_id.c_str(),
                     s->req.method.c_str(), s->req.target.c_str(),
                     s->upstream_idx >= 0 ? ups_[static_cast<std::size_t>(s->upstream_idx)].name.c_str() : "local",
                     s->status_sent, static_cast<unsigned long long>(s->bytes_to_client), ttfb, total);
    }
    auto it = sessions_.find(s->id);
    if (it != sessions_.end()) {
        graveyard_.push_back(std::move(it->second));
        sessions_.erase(it);
    }
}

std::string Gateway::metrics_json() const {
    std::ostringstream o;
    o << "{\"requests_total\":" << requests_total_ << ",\"responses_local\":" << responses_local_
      << ",\"upstream_errors\":" << upstream_errors_ << ",\"client_cancels\":" << client_cancels_
      << ",\"open_sessions\":" << sessions_.size() << ",\"policy\":\"" << policy_->name() << "\",\"upstreams\":[";
    for (std::size_t i = 0; i < ups_.size(); ++i) {
        const auto& u = ups_[i];
        if (i) o << ',';
        o << "{\"name\":\"" << json_escape(u.name) << "\",\"healthy\":" << (u.healthy ? "true" : "false")
          << ",\"inflight\":" << u.inflight << ",\"requests\":" << u.requests << ",\"failures\":" << u.failures << '}';
    }
    o << "]}";
    return o.str();
}

}  // namespace pg
