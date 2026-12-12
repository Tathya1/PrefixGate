// Single-threaded, edge-triggered epoll reverse proxy for OpenAI-compatible LLM servers.
//
// Each client connection carries one request (Connection: close in M1). The gateway parses
// the request, asks the routing Policy for an upstream, opens a non-blocking connection to it,
// forwards the rewritten request and then relays the upstream response byte-for-byte, so
// Server-Sent-Event token streams reach the client as soon as each chunk arrives.
#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "http.hpp"
#include "net.hpp"
#include "router.hpp"

namespace pg {

struct Config {
    std::string listen_host = "127.0.0.1";
    uint16_t listen_port = 8080;
    std::vector<std::string> upstreams;  // "host:port"
    std::string policy = "round_robin";
    int connect_timeout_ms = 2000;
    int request_read_timeout_ms = 30000;   // client must send a full request within this
    int upstream_idle_timeout_ms = 300000; // no upstream bytes for this long -> give up
    bool access_log = true;
};

class Gateway {
public:
    explicit Gateway(Config cfg);
    ~Gateway();
    Gateway(const Gateway&) = delete;
    Gateway& operator=(const Gateway&) = delete;

    // Resolves upstreams and binds the listener. Returns false and sets err on failure.
    bool init(std::string& err);
    // Runs until stop() is called (e.g. from a signal handler). Returns process exit code.
    int run();
    void stop() { running_ = false; }

    uint16_t bound_port() const { return bound_port_; }

private:
    using Clock = std::chrono::steady_clock;
    enum class Kind : uint8_t { kListener, kClient, kUpstream };
    enum class Phase : uint8_t { kReadRequest, kConnecting, kProxying, kResponding };

    struct Session;
    struct Handle {
        Kind kind;
        Session* session;
    };

    struct Session {
        uint64_t id = 0;
        int cfd = -1;
        int ufd = -1;
        Handle client_handle{Kind::kClient, nullptr};
        Handle upstream_handle{Kind::kUpstream, nullptr};
        Phase phase = Phase::kReadRequest;
        bool dead = false;

        std::string client_ip;
        std::string in;  // bytes read from client
        http::Request req;
        std::string request_id;

        std::string to_upstream;
        std::size_t to_upstream_off = 0;

        std::string up_head;  // upstream response header accumulation
        bool up_head_done = false;
        bool up_eof = false;
        bool upstream_paused = false;  // backpressure: client is slow
        int up_status = 0;

        std::string to_client;
        std::size_t to_client_off = 0;
        bool close_after_flush = false;
        uint64_t bytes_to_client = 0;

        int upstream_idx = -1;
        Clock::time_point started;
        Clock::time_point last_activity;
        Clock::time_point first_byte;  // first upstream byte (time-to-first-byte)
        bool got_first_byte = false;
        int status_sent = 0;
    };

    // event handlers
    void on_accept();
    void on_client(Session* s, uint32_t events);
    void on_upstream(Session* s, uint32_t events);

    // steps
    void read_client(Session* s);
    void handle_request(Session* s);
    void dispatch(Session* s);
    void upstream_connected(Session* s);
    void read_upstream(Session* s);
    void flush_upstream(Session* s);
    void flush_client(Session* s);
    void respond_local(Session* s, int code, const std::string& json);
    void fail_upstream(Session* s, int code, const std::string& why);
    void sweep_timeouts();
    void close_session(Session* s);

    std::string build_upstream_request(const Session& s) const;
    std::string rewrite_response_head(const Session& s, const http::ResponseHead& h) const;
    std::string metrics_json() const;

    Config cfg_;
    int epfd_ = -1;
    int lfd_ = -1;
    uint16_t bound_port_ = 0;
    Handle listener_handle_{Kind::kListener, nullptr};
    volatile bool running_ = true;

    std::vector<Upstream> ups_;
    std::vector<net::Endpoint> endpoints_;
    std::unique_ptr<Policy> policy_;

    std::unordered_map<uint64_t, std::unique_ptr<Session>> sessions_;
    std::vector<std::unique_ptr<Session>> graveyard_;  // freed after each epoll batch
    uint64_t next_id_ = 1;

    // counters
    uint64_t requests_total_ = 0;
    uint64_t responses_local_ = 0;
    uint64_t upstream_errors_ = 0;
    uint64_t client_cancels_ = 0;
};

}  // namespace pg
