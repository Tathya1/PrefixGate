#include "gateway.hpp"

#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <sstream>

namespace pg {
namespace {

constexpr std::size_t kReadChunk = 64 * 1024;
constexpr std::size_t kClientHighWater = 1 << 20;  // pause upstream reads above 1 MiB pending
constexpr std::size_t kMaxPipelined = http::kMaxHeaderBytes + http::kMaxBodyBytes;
constexpr int kEpollBatch = 256;

constexpr uint32_t kClientEvents = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;
constexpr uint32_t kUpstreamEvents = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;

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
    return std::string("{\"error\":{\"type\":\"") + std::string(type) + "\",\"message\":\"" + json_escape(msg) +
           "\"}}";
}

std::string fmt_rate(double r) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "%.3f", r);
    return buf;
}

bool header_has_token(std::string_view value, std::string_view token) {
    // "gzip, chunked" contains "chunked"
    std::size_t pos = 0;
    while (pos <= value.size()) {
        auto comma = value.find(',', pos);
        auto part = value.substr(pos, comma == std::string_view::npos ? std::string_view::npos : comma - pos);
        while (!part.empty() && part.front() == ' ') part.remove_prefix(1);
        while (!part.empty() && part.back() == ' ') part.remove_suffix(1);
        if (http::iequals(part, token)) return true;
        if (comma == std::string_view::npos) break;
        pos = comma + 1;
    }
    return false;
}

}  // namespace

Gateway::Gateway(Config cfg) : cfg_(std::move(cfg)), idem_(cfg_.idempotency) {}

Gateway::~Gateway() {
    for (auto& [id, s] : sessions_) {
        if (s->cfd >= 0) ::close(s->cfd);
        if (s->ufd >= 0) ::close(s->ufd);
    }
    for (auto& p : probes_)
        if (p && p->fd >= 0) ::close(p->fd);
    if (lfd_ >= 0) ::close(lfd_);
    if (epfd_ >= 0) ::close(epfd_);
}

bool Gateway::init(std::string& err) {
    if (cfg_.upstreams.empty()) {
        err = "at least one --upstream is required";
        return false;
    }
    policy_ = make_policy(cfg_.policy, cfg_.upstreams.size());
    if (!policy_) {
        err = "unknown policy: " + cfg_.policy.name;
        return false;
    }
    if (!cfg_.tenants_path.empty()) {
        if (!limits_.load_file(cfg_.tenants_path, err)) return false;
    } else {
        limits_.use_unlimited(now_s());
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
        health_.emplace_back(cfg_.health);
        probes_.emplace_back();
        next_probe_at_.push_back(0.0);  // first probe right away
    }
    if (!cfg_.wal_path.empty() && !open_wal(err)) return false;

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
                    if (!h->stale && !h->session->dead) on_upstream(h->session, events[i].events);
                    break;
                case Kind::kProbe:
                    if (!h->stale) on_probe(h->probe, events[i].events);
                    break;
            }
        }
        auto now = Clock::now();
        if (ms_between(last_sweep, now) >= 100) {
            sweep_timeouts();
            schedule_probes();
            last_sweep = now;
        }
        if (!commit_wal()) return 1;
        // Safe: no event of this batch is processed after this point.
        handle_graveyard_.clear();
        graveyard_.clear();
    }
    std::fprintf(stderr, "prefixgate shutting down (%zu open sessions)\n", sessions_.size());
    std::string err;
    if (wal_.has_pending() && !wal_.sync(err)) {
        std::fprintf(stderr, "prefixgate: final WAL sync failed: %s\n", err.c_str());
        return 1;
    }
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
        s->client_ip = net::peer_ip(fd);
        s->started = s->last_activity = Clock::now();
        epoll_event ev{};
        ev.events = kClientEvents;
        ev.data.ptr = &s->client_handle;
        if (::epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
            ::close(fd);
            continue;
        }
        ++connections_total_;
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
            // While a response is in flight the bytes belong to the next (pipelined) request.
            if (s->in.size() + static_cast<std::size_t>(n) > kMaxPipelined) {
                close_session(s);
                return;
            }
            s->in.append(buf, static_cast<std::size_t>(n));
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
        if (n < 0 && errno == EINTR) continue;
        // Peer closed (n == 0) or reset the connection (ECONNRESET: it closed with unread data, so the
        // kernel sent RST). Between requests this is a normal close; while the upstream is working it
        // means the user cancelled, so we tear down the upstream too and free the model slot.
        if (s->phase == Phase::kConnecting || s->phase == Phase::kProxying) ++client_cancels_;
        close_session(s);
        return;
    }
    if (s->phase == Phase::kReadRequest) handle_request(s);
}

void Gateway::handle_request(Session* s) {
    if (s->in.empty()) return;
    if (!s->have_request) s->started = Clock::now();  // request timer starts with its first byte
    s->have_request = true;
    auto r = http::parse_request(s->in, s->req);
    if (r.status == http::ParseStatus::kIncomplete) return;
    if (r.status == http::ParseStatus::kError) {
        respond_local(s, r.error_code, error_json("invalid_request", r.error), /*allow_keep_alive=*/false);
        return;
    }
    ++requests_total_;
    if (s->requests_served > 0) ++keepalive_reuses_;
    s->in.erase(0, r.consumed);
    s->keep_alive = s->req.keep_alive();
    auto rid = s->req.header("x-request-id");
    s->request_id = rid ? std::string(*rid) : ("pg-" + std::to_string(s->id) + "-" + std::to_string(s->requests_served));

    const auto& path = s->req.target;
    if (s->req.method == "GET" && (path == "/healthz" || path == "/metrics")) {
        respond_local(s, 200, path == "/healthz" ? std::string("{\"status\":\"ok\"}") : metrics_json(), true);
        return;
    }
    if (s->req.method == "GET" && path == "/v1/usage") {
        int code = 200;
        std::string body = usage_json(s, code);
        respond_local(s, code, body, true);
        return;
    }
    if (s->req.method == "POST") s->info = analyze_request(path, s->req.body);
    if (s->req.method == "POST") {
        if (auto key = s->req.header("idempotency-key")) {
            if (!begin_idempotency(s, *key)) return;  // replayed, or rejected
        }
    }
    if (!admit(s)) {
        conclude(s, false);  // the request never ran: free the key
        return;
    }
    dispatch(s);
}

bool Gateway::begin_idempotency(Session* s, std::string_view key) {
    if (key.empty() || key.size() > IdempotencyStore::kMaxKeyLength) {
        respond_local(s, 400, error_json("invalid_request", "Idempotency-Key must be 1-255 characters"), true);
        return false;
    }
    Tenant* t = limits_.resolve(s->req.header("authorization"));
    std::string scope = t ? t->cfg.name : std::string{};
    // Fingerprint the request as the client sent it (before any gateway rewrite of the body).
    uint64_t fp = IdempotencyStore::fingerprint(s->req.method, s->req.target, s->req.body);
    auto l = idem_.begin(scope, key, fp, wall_now());
    switch (l.outcome) {
        case IdempotencyStore::Outcome::kNew:
            s->idem_active = true;
            s->idem_scope = std::move(scope);
            s->idem_key = std::string(key);
            s->idem_fp = fp;
            return true;
        case IdempotencyStore::Outcome::kInFlight:
            respond_local(s, 409,
                          error_json("idempotency_conflict",
                                     "a request with this Idempotency-Key is still in progress; retry later"),
                          true);
            return false;
        case IdempotencyStore::Outcome::kMismatch:
            respond_local(s, 422,
                          error_json("idempotency_key_reused",
                                     "this Idempotency-Key was used for a different request"),
                          true);
            return false;
        case IdempotencyStore::Outcome::kReplay: {
            const StoredResponse& r = *l.response;
            std::string out = "HTTP/1.1 " + std::to_string(r.status) + ' ' + http::status_reason(r.status) + "\r\n";
            if (!r.content_type.empty()) out += "Content-Type: " + r.content_type + "\r\n";
            out += "Content-Length: " + std::to_string(r.body.size()) + "\r\n";
            out += "Idempotent-Replayed: true\r\nX-Request-Id: " + s->request_id + "\r\n";
            out += s->keep_alive ? "Connection: keep-alive\r\n\r\n" : "Connection: close\r\n\r\n";
            out += r.body;
            respond_raw(s, r.status, std::move(out));
            return false;
        }
    }
    return false;
}

bool Gateway::conclude(Session* s, bool upstream_complete) {
    CommitRecord rec;
    finish_idempotency(s, upstream_complete, rec);
    settle(s, rec);
    if (rec.empty() || !wal_.enabled()) return false;
    wal_.append(static_cast<uint8_t>(RecordType::kCommit), encode_commit(rec));
    return true;
}

void Gateway::finish_idempotency(Session* s, bool upstream_complete, CommitRecord& rec) {
    if (!s->idem_active) return;
    s->idem_active = false;
    const bool complete = upstream_complete && s->up_head_done && s->up_eof && s->body_complete &&
                          s->status_sent < 500 && s->capture_ok;
    if (!complete) {
        idem_.abort(s->idem_scope, s->idem_key);  // nothing reusable happened: the client may retry the key
        return;
    }
    const double wall = wall_now();
    if (wal_.enabled()) {
        IdempotencyRecord r;
        r.scope = s->idem_scope;
        r.key = s->idem_key;
        r.fingerprint = s->idem_fp;
        r.expires_at = wall + idem_.ttl();  // the same expiry the store computes below
        r.status = s->status_sent;
        r.content_type = s->capture_ctype;
        r.body = s->capture;
        if (idem_.complete(s->idem_scope, s->idem_key, StoredResponse{r.status, r.content_type, std::move(s->capture)},
                           wall))
            rec.idempotency = std::move(r);
    } else {
        idem_.complete(s->idem_scope, s->idem_key, StoredResponse{s->status_sent, s->capture_ctype, std::move(s->capture)},
                       wall);
    }
}

double Gateway::now_s() const {
    return std::chrono::duration<double>(Clock::now() - epoch_).count();
}

double Gateway::wall_now() const {
    return std::chrono::duration<double>(std::chrono::system_clock::now().time_since_epoch()).count();
}

bool Gateway::admit(Session* s) {
    auto auth = s->req.header("authorization");
    Admission a = s->info.is_generation
                      ? limits_.admit(auth, estimate_tokens(s->info.prompt.size()), s->info.max_tokens, now_s())
                      : limits_.admit_plain(auth, now_s());
    if (a.reject != Reject::kNone) {
        std::vector<http::Header> extra;
        int code = 429;
        const char* type = "rate_limit_exceeded";
        switch (a.reject) {
            case Reject::kUnauthorized: code = 401; type = "invalid_api_key"; break;
            case Reject::kTooLarge: type = "request_too_large"; break;
            case Reject::kTokens: type = "tokens_rate_limit_exceeded"; break;
            case Reject::kConcurrency: type = "concurrency_limit_exceeded"; break;
            default: break;
        }
        if (a.reject != Reject::kUnauthorized && a.reject != Reject::kTooLarge) {
            long secs = static_cast<long>(std::ceil(std::max(a.retry_after_s, 0.001)));
            extra.push_back({"Retry-After", std::to_string(secs)});
        }
        respond_local(s, code, error_json(type, a.message), true, std::move(extra));
        return false;
    }
    s->tenant = a.tenant;
    s->reserved_tokens = a.reserved;
    s->admitted = true;
    // Metering a stream needs the upstream's usage chunk; ask for it if the client did not.
    if (limits_.enabled() && cfg_.inject_stream_usage && s->info.stream && !s->info.include_usage) {
        std::string body = with_stream_usage(s->req.body);
        if (!body.empty()) s->req.body = std::move(body);
    }
    return true;
}

void Gateway::settle(Session* s, CommitRecord& rec) {
    if (!s->admitted) return;
    s->admitted = false;
    uint64_t charge = 0;
    bool estimated = false;
    if (s->sniffer.usage()) {
        charge = s->sniffer.usage()->total();  // what the model server reported
    } else if (!s->up_head_done || s->status_sent >= 400) {
        charge = 0;  // the model never produced a response for this request
    } else {
        // Streamed without a usage chunk, or cancelled mid-stream: estimate from what was seen.
        charge = estimate_tokens(s->info.prompt.size()) + s->sniffer.content_events();
        estimated = true;
    }
    limits_.settle(s->tenant, s->reserved_tokens, charge, estimated, now_s());
    if (charge == 0 || !s->tenant) return;
    // Double entry: the tenant consumed `charge` tokens that this upstream produced.
    Txn t;
    t.id = ledger_.take_id();
    t.wall_time = wall_now();
    t.reference = s->request_id;
    t.estimated = estimated;
    const auto amount = static_cast<int64_t>(charge);
    t.postings.push_back({"tenant:" + s->tenant->cfg.name, -amount});
    t.postings.push_back({"upstream:" + (s->upstream_idx >= 0 ? ups_[static_cast<std::size_t>(s->upstream_idx)].name
                                                              : std::string("local")),
                          amount});
    ledger_.apply(t);
    if (wal_.enabled()) rec.txn = std::move(t);
}

void Gateway::respond_local(Session* s, int code, const std::string& json, bool allow_keep_alive,
                            std::vector<http::Header> extra) {
    if (!allow_keep_alive) s->keep_alive = false;
    extra.push_back({"X-Request-Id", s->request_id.empty() ? "-" : s->request_id});
    respond_raw(s, code, http::make_json_response(code, json, extra, s->keep_alive));
}

void Gateway::respond_raw(Session* s, int code, std::string response) {
    ++responses_local_;
    s->phase = Phase::kResponding;
    s->status_sent = code;
    s->to_client = std::move(response);
    s->to_client_off = 0;
    s->close_after_flush = true;  // "this response ends after the flush"; finish_request decides reuse
    flush_client(s);
}

void Gateway::flush_client(Session* s) {
    for (;;) {
        std::size_t end = s->to_client.size();
        if (s->hold_tail && end > s->to_client_off) --end;  // keep the last byte back
        if (s->to_client_off >= end) break;
        ssize_t n = ::send(s->cfd, s->to_client.data() + s->to_client_off, end - s->to_client_off, MSG_NOSIGNAL);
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
    if (s->to_client_off < s->to_client.size()) {  // only the withheld byte is left
        if (s->upstream_paused) {
            s->upstream_paused = false;
            read_upstream(s);
        }
        return;
    }
    s->to_client.clear();
    s->to_client_off = 0;
    if ((s->phase == Phase::kResponding && s->close_after_flush) || (s->phase == Phase::kProxying && s->up_eof)) {
        finish_request(s);
        return;
    }
    if (s->upstream_paused) {  // client caught up: resume draining the upstream
        s->upstream_paused = false;
        read_upstream(s);
    }
}

void Gateway::finish_request(Session* s) {
    conclude(s, false);  // no-op if already done at upstream EOF
    log_request(s);
    close_upstream(s);
    ++s->requests_served;
    s->have_request = false;  // already logged
    if (!s->keep_alive) {
        close_session(s);
        return;
    }
    // Reset per-request state; keep the connection and anything already buffered from the client.
    std::string pending = std::move(s->in);
    uint32_t served = s->requests_served;
    Session fresh;
    fresh.id = s->id;
    fresh.cfd = s->cfd;
    fresh.client_handle = s->client_handle;
    fresh.client_ip = std::move(s->client_ip);
    fresh.requests_served = served;
    fresh.in = std::move(pending);
    fresh.started = fresh.last_activity = Clock::now();
    *s = std::move(fresh);
    handle_request(s);  // a pipelined request may already be complete
}

// ---------------------------------------------------------------- upstream side

void Gateway::dispatch(Session* s) {
    if (s->attempts == 0) {
        s->tried.assign(ups_.size(), false);
        s->idempotent = s->req.method == "GET" || s->req.method == "HEAD" || s->req.method == "OPTIONS" ||
                        s->req.header("idempotency-key").has_value();
    }
    ++s->attempts;
    RouteContext ctx{s->req.method, s->req.target, s->req.body, s->info.is_generation ? &s->info.prompt : nullptr};
    if (s->attempts == 1) {
        s->decision = policy_->pick(ctx, ups_);
    } else {
        // Retry: same policy, but upstreams already tried look unavailable.
        std::vector<Upstream> view = ups_;
        for (std::size_t i = 0; i < view.size(); ++i)
            if (s->tried[i]) view[i].healthy = false;
        s->decision = policy_->pick(ctx, view);
    }
    int idx = s->decision.upstream;
    if (idx < 0) {
        ++upstream_errors_;
        respond_local(s, 503, error_json("no_upstream", "no healthy upstream available"), true);
        return;
    }
    s->tried[static_cast<std::size_t>(idx)] = true;
    s->upstream_idx = idx;
    Upstream& up = ups_[static_cast<std::size_t>(idx)];
    ++up.inflight;
    ++up.requests;
    s->holds_slot = true;

    std::string err;
    bool in_progress = false;
    int fd = net::connect_nonblocking(endpoints_[static_cast<std::size_t>(idx)], in_progress, err);
    if (fd < 0) {
        fail_upstream(s, 502, "connect to " + up.name + " failed: " + err, /*sent=*/false);
        return;
    }
    s->ufd = fd;
    s->upstream_handle = std::make_unique<Handle>(Handle{Kind::kUpstream, s, false});
    s->to_upstream = build_upstream_request(*s);  // the body stays in req for a possible retry
    s->to_upstream_off = 0;
    s->phase = Phase::kConnecting;
    s->last_activity = Clock::now();
    epoll_event ev{};
    ev.events = kUpstreamEvents;
    ev.data.ptr = s->upstream_handle.get();
    if (::epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
        fail_upstream(s, 502, std::string("epoll_ctl(upstream): ") + std::strerror(errno), /*sent=*/false);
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
        // Expect: 100-continue is answered by us (we already hold the body); forwarding it would make the
        // upstream send an interim 100 response that this relay would mistake for the final one.
        if (http::is_hop_by_hop(h.name) || http::iequals(h.name, "host") || http::iequals(h.name, "content-length") ||
            http::iequals(h.name, "x-request-id") || http::iequals(h.name, "expect"))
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
        if (!(events & (EPOLLOUT | EPOLLERR | EPOLLHUP))) return;
        int soerr = 0;
        socklen_t len = sizeof(soerr);
        ::getsockopt(s->ufd, SOL_SOCKET, SO_ERROR, &soerr, &len);
        if (soerr != 0) {
            fail_upstream(s, 502,
                          "connect to " + ups_[static_cast<std::size_t>(s->upstream_idx)].name +
                              " failed: " + std::strerror(soerr),
                          /*sent=*/false);
            return;
        }
        upstream_connected(s);
        if (s->dead || s->ufd < 0) return;
    }
    if (events & EPOLLOUT) {
        flush_upstream(s);
        if (s->dead || s->ufd < 0) return;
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
        fail_upstream(s, 502, std::string("write to upstream failed: ") + std::strerror(errno),
                      /*sent=*/s->to_upstream_off > 0);
        return;
    }
    if (!s->to_upstream.empty()) {
        s->to_upstream.clear();
        s->to_upstream.shrink_to_fit();
    }
}

void Gateway::read_upstream(Session* s) {
    char buf[kReadChunk];
    while (s->ufd >= 0) {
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
                        fail_upstream(s, 502, "upstream response header too large", true);
                        return;
                    }
                    continue;
                }
                http::ResponseHead head;
                if (!http::parse_response_head(std::string_view(s->up_head).substr(0, end), head)) {
                    fail_upstream(s, 502, "malformed upstream response", true);
                    return;
                }
                // Passive health signal: gateway-style errors count against the upstream.
                const bool bad = head.status == 502 || head.status == 503 || head.status == 504;
                record_upstream_result(s->upstream_idx, !bad);
                if (bad && can_retry(s, /*sent=*/true)) {
                    // Nothing has reached the client yet: drop this response and try elsewhere.
                    fail_upstream(s, head.status, "upstream returned " + std::to_string(head.status), true,
                                  /*record_health=*/false);
                    return;
                }
                s->up_head_done = true;
                s->status_sent = head.status;
                s->to_client += rewrite_response_head(*s, head);
                std::string rest = s->up_head.substr(end);
                s->up_head.clear();
                s->up_head.shrink_to_fit();
                if (!rest.empty()) on_upstream_body(s, rest);
            } else {
                on_upstream_body(s, chunk);
            }
            flush_client(s);
            if (s->dead) return;
            continue;
        }
        if (n == 0) {
            on_upstream_eof(s);
            return;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) return;
        if (errno == EINTR) continue;
        if (!s->up_head_done) {
            fail_upstream(s, 502, std::string("upstream read failed: ") + std::strerror(errno), true);
        } else {
            // Mid-stream failure: the status line is already out, so we can only cut the stream.
            ++upstream_errors_;
            ++ups_[static_cast<std::size_t>(s->upstream_idx)].failures;
            record_upstream_result(s->upstream_idx, false);
            close_session(s);
        }
        return;
    }
}

void Gateway::on_upstream_body(Session* s, std::string_view data) {
    s->body_seen += data.size();
    if (s->sniffer.active()) s->sniffer.feed(data);  // a copy for metering; the relay is untouched
    if (s->idem_active && s->capture_ok) {
        const std::size_t limit = cfg_.idempotency.max_body;
        auto add = [s, limit](std::string_view d) {
            if (!s->capture_ok) return;
            if (s->capture.size() + d.size() > limit) {
                s->capture_ok = false;  // too big to replay; the key will be released
                std::string().swap(s->capture);
                return;
            }
            s->capture.append(d);
        };
        if (s->capture_chunked) {
            s->capture_dechunk.feed(data, add);
            if (!s->capture_dechunk.ok()) s->capture_ok = false;
        } else {
            add(data);
        }
    }
    if (s->framing == Framing::kChunked) {
        s->chunk_tail.append(data);
        if (s->chunk_tail.size() > 5) s->chunk_tail.erase(0, s->chunk_tail.size() - 5);
    }
    if (s->reframe_chunked) {
        char hex[20];
        std::snprintf(hex, sizeof(hex), "%zx\r\n", data.size());
        s->to_client += hex;
        s->to_client.append(data);
        s->to_client += "\r\n";
    } else {
        s->to_client.append(data);
    }
}

void Gateway::on_upstream_eof(Session* s) {
    if (!s->up_head_done) {
        fail_upstream(s, 502, "upstream closed before sending a response", true);
        return;
    }
    s->up_eof = true;
    s->sniffer.finish();
    close_upstream(s);  // the upstream's job is done; free its socket now
    // Only reuse the client connection if the response body is provably complete.
    s->body_complete = true;
    switch (s->framing) {
        case Framing::kNoBody: break;
        case Framing::kLength:
            if (s->body_seen != s->body_expected) s->body_complete = false;  // truncated upstream response
            break;
        case Framing::kChunked:
            if (s->chunk_tail != "0\r\n\r\n") s->body_complete = false;  // truncated (or uses trailers)
            break;
        case Framing::kClose:
            if (s->reframe_chunked) s->to_client += "0\r\n\r\n";
            break;
    }
    if (!s->body_complete) s->keep_alive = false;
    // The response is complete upstream: record the idempotent result and charge the tenant now, before
    // the client receives the last byte (and can retry or move on). With a WAL, the last byte also waits
    // for the record to be on disk (released by commit_wal at the end of this event-loop batch).
    if (conclude(s, /*upstream_complete=*/true)) {
        s->wal_wait = true;
        wal_waiters_.push_back(s->id);
    } else {
        s->hold_tail = false;
    }
    flush_client(s);  // finishes the request once everything is delivered
}

std::string Gateway::rewrite_response_head(Session& s, const http::ResponseHead& h) {
    // Work out how the body is delimited (RFC 9112 §6.3).
    // A flag + value rather than std::optional: GCC 11 reports a false -Wmaybe-uninitialized on *clen.
    bool has_clen = false;
    uint64_t clen = 0;
    bool chunked = false;
    bool event_stream = false;
    std::string ctype;
    for (const auto& hd : h.headers) {
        if (http::iequals(hd.name, "transfer-encoding") && header_has_token(hd.value, "chunked")) chunked = true;
        if (http::iequals(hd.name, "content-type")) {
            ctype = hd.value;
            if (hd.value.find("text/event-stream") != std::string::npos) event_stream = true;
        }
        if (http::iequals(hd.name, "content-length")) {
            try {
                clen = std::stoull(hd.value);
                has_clen = true;
            } catch (...) {
                has_clen = false;
            }
        }
    }
    const bool no_body = s.req.method == "HEAD" || h.status == 204 || h.status == 304 || (h.status >= 100 && h.status < 200);
    if (no_body) {
        s.framing = Framing::kNoBody;
    } else if (chunked) {
        s.framing = Framing::kChunked;
    } else if (has_clen) {
        s.framing = Framing::kLength;
        s.body_expected = clen;
    } else {
        s.framing = Framing::kClose;
        // The body ends when the upstream closes. To keep the client connection, re-frame it as chunked
        // (HTTP/1.1 clients only); otherwise the client connection must close too.
        if (s.keep_alive && s.req.version == "HTTP/1.1") {
            s.reframe_chunked = true;
        } else {
            s.keep_alive = false;
        }
    }
    if (s.admitted && s.framing != Framing::kNoBody && h.status < 400) s.sniffer.begin(chunked, event_stream);
    if (s.idem_active) {
        s.capture_ok = true;
        s.capture_chunked = s.framing == Framing::kChunked;
        s.capture_ctype = ctype;
        s.capture.clear();
    }
    // The result and the charge must be recorded (and, with a WAL, durable) before the client can see the
    // response end.
    if (s.idem_active || (wal_.enabled() && s.admitted)) s.hold_tail = true;

    std::string out;
    out.reserve(320);
    out += "HTTP/1.1 ";
    out += std::to_string(h.status);
    out += ' ';
    out += h.reason.empty() ? http::status_reason(h.status) : h.reason;
    out += "\r\n";
    for (const auto& hd : h.headers) {
        // Transfer-Encoding stays: the body bytes are relayed untouched, so chunk framing must be preserved.
        if (http::iequals(hd.name, "connection") || http::iequals(hd.name, "keep-alive") ||
            http::iequals(hd.name, "proxy-connection"))
            continue;
        out += hd.name;
        out += ": ";
        out += hd.value;
        out += "\r\n";
    }
    if (s.reframe_chunked) out += "Transfer-Encoding: chunked\r\n";
    out += "X-PrefixGate-Upstream: ";
    out += ups_[static_cast<std::size_t>(s.upstream_idx)].name;
    out += "\r\nX-PrefixGate-Attempts: ";
    out += std::to_string(s.attempts);
    out += "\r\nX-PrefixGate-Route: ";
    out += to_string(s.decision.reason);
    out += "\r\nX-PrefixGate-Match: ";
    out += fmt_rate(s.decision.match_rate);
    out += "\r\nX-Request-Id: ";
    out += s.request_id;
    out += s.keep_alive ? "\r\nConnection: keep-alive\r\n\r\n" : "\r\nConnection: close\r\n\r\n";
    return out;
}

bool Gateway::can_retry(const Session* s, bool sent) const {
    if (s->attempts >= cfg_.max_attempts) return false;
    if (s->bytes_to_client > 0 || s->up_head_done) return false;  // the client already has part of a response
    // If the upstream may have received the request, re-sending could run (and bill) it twice. Only safe
    // for requests the client marked as idempotent.
    if (sent && !s->idempotent) return false;
    for (std::size_t i = 0; i < ups_.size(); ++i)
        if (ups_[i].healthy && !s->tried[i]) return true;
    return false;
}

void Gateway::fail_upstream(Session* s, int code, const std::string& why, bool sent, bool record_health) {
    ++upstream_errors_;
    if (s->upstream_idx >= 0) {
        ++ups_[static_cast<std::size_t>(s->upstream_idx)].failures;
        if (record_health) record_upstream_result(s->upstream_idx, false);
    }
    close_upstream(s);
    if (s->bytes_to_client > 0 || s->up_head_done) {  // response already started: can only cut it
        close_session(s);
        return;
    }
    if (can_retry(s, sent)) {
        ++retries_;
        if (cfg_.access_log)
            std::fprintf(stderr, "%s attempt %d failed (%s); retrying on another upstream\n", s->request_id.c_str(),
                         s->attempts, why.c_str());
        // Reset per-attempt state; the admission, request and client side stay as they are.
        s->up_head.clear();
        s->up_eof = false;
        s->upstream_paused = false;
        s->framing = Framing::kClose;
        s->reframe_chunked = false;
        s->body_expected = s->body_seen = 0;
        s->chunk_tail.clear();
        s->got_first_byte = false;
        s->to_upstream.clear();
        s->to_upstream_off = 0;
        dispatch(s);
        return;
    }
    respond_local(s, code, error_json("upstream_error", why), /*allow_keep_alive=*/true);
}

// ---------------------------------------------------------------- housekeeping

void Gateway::sweep_timeouts() {
    auto now = Clock::now();
    std::vector<Session*> expired_close, expired_connect, expired_idle;
    for (auto& [id, sp] : sessions_) {
        Session* s = sp.get();
        long idle = ms_between(s->last_activity, now);
        switch (s->phase) {
            case Phase::kReadRequest:
                if (idle > (s->in.empty() ? cfg_.keepalive_timeout_ms : cfg_.request_read_timeout_ms))
                    expired_close.push_back(s);
                break;
            case Phase::kConnecting:
                if (idle > cfg_.connect_timeout_ms) expired_connect.push_back(s);
                break;
            case Phase::kProxying:
                if (idle > cfg_.upstream_idle_timeout_ms) expired_idle.push_back(s);
                break;
            case Phase::kResponding:
                if (idle > cfg_.request_read_timeout_ms) expired_close.push_back(s);
                break;
        }
    }
    for (Session* s : expired_close) close_session(s);
    for (Session* s : expired_connect) fail_upstream(s, 504, "connect timeout", /*sent=*/false);
    for (Session* s : expired_idle) fail_upstream(s, 504, "upstream idle timeout", /*sent=*/true);
}

void Gateway::close_upstream(Session* s) {
    if (s->ufd >= 0) {
        ::epoll_ctl(epfd_, EPOLL_CTL_DEL, s->ufd, nullptr);
        ::close(s->ufd);
        s->ufd = -1;
    }
    if (s->upstream_handle) {
        s->upstream_handle->stale = true;
        handle_graveyard_.push_back(std::move(s->upstream_handle));
    }
    if (s->holds_slot) {
        auto& up = ups_[static_cast<std::size_t>(s->upstream_idx)];
        if (up.inflight > 0) --up.inflight;
        s->holds_slot = false;
    }
}

void Gateway::close_session(Session* s) {
    if (s->dead) return;
    s->dead = true;
    conclude(s, false);
    if (s->have_request && !s->req.method.empty()) log_request(s);
    if (s->cfd >= 0) {
        ::epoll_ctl(epfd_, EPOLL_CTL_DEL, s->cfd, nullptr);
        ::close(s->cfd);
        s->cfd = -1;
    }
    close_upstream(s);
    auto it = sessions_.find(s->id);
    if (it != sessions_.end()) {
        graveyard_.push_back(std::move(it->second));
        sessions_.erase(it);
    }
}

void Gateway::log_request(const Session* s) const {
    if (!cfg_.access_log) return;
    const char* up = s->upstream_idx >= 0 ? ups_[static_cast<std::size_t>(s->upstream_idx)].name.c_str() : "local";
    auto now = Clock::now();
    long total = ms_between(s->started, now);
    long ttfb = s->got_first_byte ? ms_between(s->started, s->first_byte) : -1;
    std::fprintf(stderr, "%s %s %s -> %s route=%s match=%.2f status=%d bytes=%llu ttfb_ms=%ld total_ms=%ld\n",
                 s->request_id.c_str(), s->req.method.c_str(), s->req.target.c_str(), up,
                 std::string(to_string(s->decision.reason)).c_str(), s->decision.match_rate, s->status_sent,
                 static_cast<unsigned long long>(s->bytes_to_client), ttfb, total);
}

// ---------------------------------------------------------------- health

void Gateway::record_upstream_result(int idx, bool ok) {
    if (idx < 0) return;
    auto i = static_cast<std::size_t>(idx);
    health_[i].on_request(ok, now_s());
    update_availability(i, ok ? "request succeeded" : "request failures");
}

void Gateway::update_availability(std::size_t i, const char* why) {
    bool avail = health_[i].available(now_s());
    if (avail == ups_[i].healthy) return;
    ups_[i].healthy = avail;
    std::fprintf(stderr, "prefixgate: upstream %s is now %s (%s)\n", ups_[i].name.c_str(), avail ? "UP" : "DOWN",
                 why);
    // A replica that went away may come back empty (restart): forget what we believed it cached.
    if (!avail) policy_->upstream_reset(i);
}

void Gateway::schedule_probes() {
    double now = now_s();
    for (std::size_t i = 0; i < ups_.size(); ++i) {
        if (probes_[i] && now - probes_[i]->started > cfg_.health.timeout_s) finish_probe(i, false, "probe timeout");
        if (!probes_[i] && cfg_.health.interval_s > 0 && now >= next_probe_at_[i]) start_probe(i);
        update_availability(i, "ejection expired");  // passive ejections end on their own
    }
    idem_.expire(wall_now());
}

void Gateway::start_probe(std::size_t i) {
    auto p = std::make_unique<Probe>();
    p->upstream = i;
    p->started = now_s();
    std::string err;
    bool in_progress = false;
    p->fd = net::connect_nonblocking(endpoints_[i], in_progress, err);
    if (p->fd < 0) {
        health_[i].on_probe(false);
        next_probe_at_[i] = now_s() + cfg_.health.interval_s;
        update_availability(i, "health check connect failed");
        return;
    }
    p->connecting = in_progress;
    p->out = "GET " + cfg_.health_path + " HTTP/1.1\r\nHost: " + ups_[i].name +
             "\r\nUser-Agent: prefixgate-health\r\nConnection: close\r\n\r\n";
    p->handle = std::make_unique<Handle>(Handle{Kind::kProbe, nullptr, false, p.get()});
    epoll_event ev{};
    ev.events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;
    ev.data.ptr = p->handle.get();
    if (::epoll_ctl(epfd_, EPOLL_CTL_ADD, p->fd, &ev) < 0) {
        ::close(p->fd);
        health_[i].on_probe(false);
        next_probe_at_[i] = now_s() + cfg_.health.interval_s;
        return;
    }
    Probe* raw = p.get();
    probes_[i] = std::move(p);
    if (!in_progress) on_probe(raw, EPOLLOUT);
}

void Gateway::on_probe(Probe* p, uint32_t events) {
    const std::size_t i = p->upstream;
    if (p->connecting) {
        if (!(events & (EPOLLOUT | EPOLLERR | EPOLLHUP))) return;
        int soerr = 0;
        socklen_t len = sizeof(soerr);
        ::getsockopt(p->fd, SOL_SOCKET, SO_ERROR, &soerr, &len);
        if (soerr != 0) {
            finish_probe(i, false, "health check connect failed");
            return;
        }
        p->connecting = false;
    }
    while (p->off < p->out.size()) {
        ssize_t n = ::send(p->fd, p->out.data() + p->off, p->out.size() - p->off, MSG_NOSIGNAL);
        if (n > 0) {
            p->off += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
        if (n < 0 && errno == EINTR) continue;
        finish_probe(i, false, "health check write failed");
        return;
    }
    char buf[4096];
    for (;;) {
        ssize_t n = ::recv(p->fd, buf, sizeof(buf), 0);
        if (n > 0) {
            if (p->in.size() < 8192) p->in.append(buf, static_cast<std::size_t>(n));
            auto end = http::find_header_end(p->in);
            if (end != std::string::npos) {
                http::ResponseHead h;
                bool ok = http::parse_response_head(std::string_view(p->in).substr(0, end), h) && h.status >= 200 &&
                          h.status < 300;
                finish_probe(i, ok, ok ? "health check passed" : "health check returned an error status");
                return;
            }
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
        if (n < 0 && errno == EINTR) continue;
        finish_probe(i, false, "health check connection closed");
        return;
    }
}

void Gateway::finish_probe(std::size_t i, bool ok, const char* why) {
    auto& p = probes_[i];
    if (p) {
        if (p->fd >= 0) {
            ::epoll_ctl(epfd_, EPOLL_CTL_DEL, p->fd, nullptr);
            ::close(p->fd);
        }
        if (p->handle) {
            p->handle->stale = true;
            handle_graveyard_.push_back(std::move(p->handle));
        }
        p.reset();
    }
    health_[i].on_probe(ok);
    next_probe_at_[i] = now_s() + cfg_.health.interval_s;
    update_availability(i, why);
}

// ---------------------------------------------------------------- write-ahead log and ledger

bool Gateway::open_wal(std::string& err) {
    const double wall = wall_now();
    std::string bad;
    auto on_record = [this, wall, &bad](uint8_t type, std::string_view payload) {
        if (bad.empty()) replay_record(type, payload, wall, bad);
    };
    if (!wal_.open(cfg_.wal_path, cfg_.wal_fsync, on_record, wal_replay_, err)) return false;
    if (!bad.empty()) {
        // The record's checksum was fine, so this is not a torn write: refuse to guess about billing data.
        err = cfg_.wal_path + ": " + bad;
        return false;
    }
    wal_live_bytes_ = wal_.size_bytes();
    std::fprintf(stderr,
                 "prefixgate: WAL %s: replayed %llu records (%llu ledger txns, %zu idempotent results live)",
                 cfg_.wal_path.c_str(), static_cast<unsigned long long>(wal_replay_.records),
                 static_cast<unsigned long long>(ledger_.txns()), idem_.completed());
    if (wal_replay_.truncated_bytes > 0)
        std::fprintf(stderr, "; dropped %llu bytes after the last good record (%s)",
                     static_cast<unsigned long long>(wal_replay_.truncated_bytes), wal_replay_.stop_reason.c_str());
    std::fprintf(stderr, "\n");
    if (ledger_.total() != 0)
        std::fprintf(stderr, "prefixgate: WARNING: ledger does not balance after replay (total %lld)\n",
                     static_cast<long long>(ledger_.total()));
    return true;
}

void Gateway::replay_record(uint8_t type, std::string_view payload, double wall, std::string& bad) {
    switch (static_cast<RecordType>(type)) {
        case RecordType::kLedgerTxn: {
            auto t = decode_txn(payload);
            if (!t) {
                bad = "undecodable ledger record";
                return;
            }
            ledger_.apply(*t);
            return;
        }
        case RecordType::kIdempotencyResult: {
            auto r = decode_idempotency(payload);
            if (!r) {
                bad = "undecodable idempotency record";
                return;
            }
            apply_idempotency_record(*r, wall);
            return;
        }
        case RecordType::kCommit: {
            auto c = decode_commit(payload);
            if (!c) {
                bad = "undecodable commit record";
                return;
            }
            if (c->txn) ledger_.apply(*c->txn);
            if (c->idempotency) apply_idempotency_record(*c->idempotency, wall);
            return;
        }
    }
    bad = "unknown record type " + std::to_string(type);
}

void Gateway::apply_idempotency_record(const IdempotencyRecord& r, double wall) {
    idem_.restore(r.scope, r.key, r.fingerprint, StoredResponse{r.status, r.content_type, r.body}, r.expires_at, wall);
}

bool Gateway::commit_wal() {
    while (wal_.has_pending()) {
        // Tests widen the window between "appended" and "on disk" so a SIGKILL reliably lands inside it.
        if (cfg_.debug_wal_delay_ms > 0) ::usleep(static_cast<useconds_t>(cfg_.debug_wal_delay_ms) * 1000);
        std::string err;
        if (!wal_.sync(err)) {
            // Fail-stop: once a write or fdatasync has failed, the kernel may have dropped the data, and
            // retrying can report success for pages that never reached the disk. Responses still waiting
            // for this sync are never released, so no client is told something we cannot back up.
            std::fprintf(stderr, "prefixgate: FATAL: write-ahead log sync failed: %s\n", err.c_str());
            return false;
        }
        // Releasing a response can finish its request and start a pipelined one that appends again, so
        // loop until nothing is pending.
        std::vector<uint64_t> ready;
        ready.swap(wal_waiters_);
        for (uint64_t id : ready) {
            auto it = sessions_.find(id);
            if (it == sessions_.end()) continue;
            Session* s = it->second.get();
            if (s->dead || !s->wal_wait) continue;
            s->wal_wait = false;
            s->hold_tail = false;
            flush_client(s);
        }
    }
    if (wal_.enabled() && wal_.size_bytes() > cfg_.wal_compact_bytes && wal_.size_bytes() > 2 * wal_live_bytes_)
        compact_wal();
    return true;
}

void Gateway::compact_wal() {
    // The new log holds the current state only: one balanced snapshot transaction carrying every non-zero
    // balance, plus the idempotent results that have not expired. Nothing is pending here (commit_wal has
    // just synced), and keys still in flight are not in the log at all.
    const double wall = wall_now();
    std::string records;
    Txn snap = ledger_.snapshot(wall);
    if (!snap.postings.empty()) records += Wal::frame(static_cast<uint8_t>(RecordType::kLedgerTxn), encode_txn(snap));
    idem_.for_each_completed(
        [&records](std::string_view scope, std::string_view key, uint64_t fp, double expires_at, const StoredResponse& r) {
            IdempotencyRecord rec{std::string(scope), std::string(key), fp, expires_at, r.status, r.content_type, r.body};
            records += Wal::frame(static_cast<uint8_t>(RecordType::kIdempotencyResult), encode_idempotency(rec));
        });
    const uint64_t before = wal_.size_bytes();
    std::string err;
    if (!wal_.rewrite(records, err)) {
        // The old log is untouched (the rename is the commit point); keep appending to it.
        std::fprintf(stderr, "prefixgate: WAL compaction failed (continuing on the old log): %s\n", err.c_str());
        wal_live_bytes_ = wal_.size_bytes();
        return;
    }
    ++wal_compactions_;
    wal_live_bytes_ = wal_.size_bytes();
    std::fprintf(stderr, "prefixgate: WAL compacted %llu -> %llu bytes\n", static_cast<unsigned long long>(before),
                 static_cast<unsigned long long>(wal_live_bytes_));
}

std::string Gateway::usage_json(const Session* s, int& code) {
    // The calling tenant's consumption, from the ledger (so it survives restarts when a WAL is configured).
    Tenant* t = limits_.resolve(s->req.header("authorization"));
    if (!t) {
        code = 401;
        return error_json("invalid_api_key", "unknown or missing API key");
    }
    std::ostringstream o;
    o << "{\"object\":\"usage\",\"tenant\":\"" << json_escape(t->cfg.name)
      << "\",\"tokens_charged\":" << -ledger_.balance("tenant:" + t->cfg.name)
      << ",\"durable\":" << (wal_.enabled() ? "true" : "false") << '}';
    return o.str();
}

std::string Gateway::metrics_json() const {
    std::ostringstream o;
    o << "{\"requests_total\":" << requests_total_ << ",\"responses_local\":" << responses_local_
      << ",\"upstream_errors\":" << upstream_errors_ << ",\"client_cancels\":" << client_cancels_
      << ",\"connections_total\":" << connections_total_ << ",\"keepalive_reuses\":" << keepalive_reuses_
      << ",\"retries\":" << retries_
      << ",\"open_sessions\":" << sessions_.size() << ",\"policy\":\"" << policy_->name() << "\"";
    auto extra = policy_->metrics_fields();
    if (!extra.empty()) o << ',' << extra;
    if (limits_.enabled()) o << ',' << limits_.metrics_fields();
    o << ",\"idempotency\":{\"completed\":" << idem_.completed() << ",\"in_flight\":" << idem_.in_flight()
      << ",\"stored\":" << idem_.stored << ",\"replays\":" << idem_.replays << ",\"conflicts\":" << idem_.conflicts
      << ",\"mismatches\":" << idem_.mismatches << ",\"too_large\":" << idem_.too_large << '}';
    o << ",\"ledger\":{\"txns\":" << ledger_.txns() << ",\"imbalance\":" << ledger_.total()
      << ",\"rejected\":" << ledger_.rejected() << ",\"balances\":{";
    bool first = true;
    for (const auto& [account, bal] : ledger_.balances()) {
        if (!first) o << ',';
        first = false;
        o << '"' << json_escape(account) << "\":" << bal;
    }
    o << "}}";
    o << ",\"wal\":{\"enabled\":" << (wal_.enabled() ? "true" : "false") << ",\"bytes\":" << wal_.size_bytes()
      << ",\"appends\":" << wal_.appends() << ",\"syncs\":" << wal_.syncs() << ",\"compactions\":" << wal_compactions_
      << ",\"replayed_records\":" << wal_replay_.records << ",\"truncated_bytes\":" << wal_replay_.truncated_bytes
      << '}';
    o << ",\"upstreams\":[";
    for (std::size_t i = 0; i < ups_.size(); ++i) {
        const auto& u = ups_[i];
        if (i) o << ',';
        const auto& h = health_[i];
        o << "{\"name\":\"" << json_escape(u.name) << "\",\"healthy\":" << (u.healthy ? "true" : "false")
          << ",\"probe_healthy\":" << (h.probe_healthy() ? "true" : "false")
          << ",\"ejected\":" << (h.ejected(now_s()) ? "true" : "false") << ",\"ejections\":" << h.ejections()
          << ",\"probe_failures\":" << h.probe_failures()
          << ",\"inflight\":" << u.inflight << ",\"requests\":" << u.requests << ",\"failures\":" << u.failures << '}';
    }
    o << "]}";
    return o.str();
}

}  // namespace pg
