// Single-threaded, edge-triggered epoll reverse proxy for OpenAI-compatible LLM servers.
//
// The gateway parses each client request, asks the routing Policy for an upstream, opens a non-blocking
// connection to it, forwards the rewritten request and relays the response byte-for-byte, so
// Server-Sent-Event token streams reach the client as soon as each chunk arrives.
//
// Client connections are persistent (HTTP/1.1 keep-alive, pipelining-safe). Upstream connections are
// one-per-request (Connection: close), which makes "upstream EOF" the end of every response; when such a
// response has no length of its own, it is re-framed as chunked so the client connection can be reused.
#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "health.hpp"
#include "http.hpp"
#include "idempotency.hpp"
#include "ledger.hpp"
#include "limits.hpp"
#include "net.hpp"
#include "prompt.hpp"
#include "router.hpp"
#include "usage.hpp"
#include "wal.hpp"

namespace pg {

struct Config {
    std::string listen_host = "127.0.0.1";
    uint16_t listen_port = 8080;
    std::vector<std::string> upstreams;  // "host:port"
    PolicyOptions policy;
    int connect_timeout_ms = 2000;
    int request_read_timeout_ms = 30000;    // a started request must complete within this
    int keepalive_timeout_ms = 60000;       // idle keep-alive connections are closed after this
    int upstream_idle_timeout_ms = 300000;  // no upstream bytes for this long -> give up
    std::string tenants_path;                // JSON tenant/limit config; empty = no limits
    HealthOptions health;                    // active probes + passive outlier ejection
    std::string health_path = "/health";
    int max_attempts = 2;                    // per request, across different upstreams
    IdempotencyStore::Options idempotency;
    bool inject_stream_usage = true;         // ask upstreams for a usage chunk when metering streams
    std::string wal_path;                    // write-ahead log for the ledger and idempotent results; empty = off
    bool wal_fsync = true;                   // false: write but skip fdatasync (benchmarks only; not crash-safe)
    uint64_t wal_compact_bytes = 64ull << 20;  // compact the log once it grows past this
    int debug_wal_delay_ms = 0;              // fault injection: stall before each WAL write (tests only)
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
    enum class Kind : uint8_t { kListener, kClient, kUpstream, kProbe };
    enum class Phase : uint8_t { kReadRequest, kConnecting, kProxying, kResponding };
    // How the end of the upstream response body is delimited.
    enum class Framing : uint8_t { kNoBody, kLength, kChunked, kClose };

    struct Session;
    struct Probe;
    // epoll_event.data.ptr points at a Handle. Upstream connections get a fresh Handle each time, and a
    // closed one is only marked stale (freed after the epoll batch): with keep-alive a session can close
    // one upstream socket and open another inside a single batch, and the kernel may even reuse the fd
    // number, so a leftover event must be recognisable as belonging to the old connection.
    struct Handle {
        Kind kind;
        Session* session;
        bool stale = false;
        Probe* probe = nullptr;  // kProbe only
    };

    // One in-flight active health check (GET <health_path>) against an upstream.
    struct Probe {
        std::size_t upstream = 0;
        int fd = -1;
        bool connecting = true;
        std::string out;
        std::size_t off = 0;
        std::string in;
        double started = 0;
        std::unique_ptr<Handle> handle;
    };

    struct Session {
        uint64_t id = 0;
        int cfd = -1;
        int ufd = -1;
        Handle client_handle{Kind::kClient, nullptr};
        std::unique_ptr<Handle> upstream_handle;  // one per upstream connection
        Phase phase = Phase::kReadRequest;
        bool dead = false;
        std::string client_ip;
        uint32_t requests_served = 0;  // on this client connection

        std::string in;  // bytes read from the client not yet consumed (may hold a pipelined request)

        // ---- per-request state, reset by finish_request() ----
        http::Request req;
        bool have_request = false;
        bool keep_alive = false;  // may this client connection be reused after the response?
        std::string request_id;
        Decision decision;
        RequestInfo info;          // parsed once from the body
        Tenant* tenant = nullptr;  // set when admitted; settled exactly once
        uint64_t reserved_tokens = 0;
        bool admitted = false;
        UsageSniffer sniffer;
        // Idempotency-Key handling: the key is held while this request runs; the decoded response is
        // captured so it can be replayed.
        bool idem_active = false;
        std::string idem_scope, idem_key;
        uint64_t idem_fp = 0;
        bool capture_ok = false;
        bool capture_chunked = false;
        ChunkedDecoder capture_dechunk;
        std::string capture;
        std::string capture_ctype;
        bool body_complete = false;  // the upstream body ended where its framing said it would
        // While set, the final byte of the response is withheld from the client. A client that has the
        // whole response may immediately retry or rely on it, so anything that must happen "before the
        // client knows" (recording the idempotent result and the charge, and making them durable) happens
        // first.
        bool hold_tail = false;
        bool wal_wait = false;  // the tail is held until this request's WAL record is synced

        std::string to_upstream;
        std::size_t to_upstream_off = 0;

        std::string up_head;  // upstream response header accumulation
        bool up_head_done = false;
        bool up_eof = false;
        bool upstream_paused = false;  // backpressure: client is slow
        Framing framing = Framing::kClose;
        bool reframe_chunked = false;  // wrap a close-delimited body in chunked encoding
        uint64_t body_expected = 0;    // kLength
        uint64_t body_seen = 0;
        std::string chunk_tail;  // last bytes of a chunked body, to verify the terminator

        std::string to_client;
        std::size_t to_client_off = 0;
        bool close_after_flush = false;
        uint64_t bytes_to_client = 0;

        int upstream_idx = -1;
        bool holds_slot = false;  // counted in ups_[upstream_idx].inflight
        int attempts = 0;
        std::vector<bool> tried;  // upstreams already tried for this request
        bool idempotent = false;  // safe to re-send after the upstream may have seen it
        Clock::time_point started;
        Clock::time_point last_activity;
        Clock::time_point first_byte;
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
    void on_upstream_body(Session* s, std::string_view data);
    void on_upstream_eof(Session* s);
    void flush_upstream(Session* s);
    void flush_client(Session* s);
    void respond_local(Session* s, int code, const std::string& json, bool allow_keep_alive,
                       std::vector<http::Header> extra = {});
    bool admit(Session* s);   // false if a rejection response was sent
    bool begin_idempotency(Session* s, std::string_view key);  // false if it already answered the client
    // Ends the request's bookkeeping exactly once: stores the idempotent result (or frees the key),
    // charges the tenant in the limits and the ledger, and appends both to the WAL as one record. Returns
    // true if a record was appended, i.e. the client must not see the response end until it is synced.
    bool conclude(Session* s, bool upstream_complete);
    void finish_idempotency(Session* s, bool upstream_complete, CommitRecord& rec);
    void settle(Session* s, CommitRecord& rec);
    void respond_raw(Session* s, int code, std::string response);
    double now_s() const;   // monotonic, for timeouts and rate limits
    double wall_now() const;  // Unix time, for anything persisted (idempotency expiry, ledger timestamps)

    // write-ahead log
    bool open_wal(std::string& err);
    void replay_record(uint8_t type, std::string_view payload, double wall, std::string& bad);
    void apply_idempotency_record(const IdempotencyRecord& r, double wall);
    // Group commit: one fdatasync for everything appended during this event-loop batch, then releases the
    // responses that were waiting for it. Returns false if the log can no longer be written.
    bool commit_wal();
    void compact_wal();
    std::string usage_json(const Session* s, int& code);
    // Upstream attempt failed before the response started. `sent`: the upstream may have received the
    // request. Retries on another upstream when that is safe; otherwise answers the client with `code`.
    void fail_upstream(Session* s, int code, const std::string& why, bool sent, bool record_health = true);
    bool can_retry(const Session* s, bool sent) const;
    void finish_request(Session* s);  // response fully delivered
    void sweep_timeouts();
    void close_upstream(Session* s);
    void close_session(Session* s);
    void log_request(const Session* s) const;

    // health
    void schedule_probes();
    void start_probe(std::size_t i);
    void on_probe(Probe* p, uint32_t events);
    void finish_probe(std::size_t i, bool ok, const char* why);
    void record_upstream_result(int idx, bool ok);
    void update_availability(std::size_t i, const char* why);

    std::string build_upstream_request(const Session& s) const;
    std::string rewrite_response_head(Session& s, const http::ResponseHead& h);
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
    std::vector<HealthState> health_;
    std::vector<std::unique_ptr<Probe>> probes_;  // per upstream; null when no probe is in flight
    std::vector<double> next_probe_at_;
    Limits limits_;
    IdempotencyStore idem_;
    Ledger ledger_;
    Wal wal_;
    WalReplayResult wal_replay_;
    std::vector<uint64_t> wal_waiters_;  // session ids whose response tail waits for the next sync
    uint64_t wal_live_bytes_ = 0;        // log size right after the last open/compaction
    uint64_t wal_compactions_ = 0;
    Clock::time_point epoch_ = Clock::now();

    std::unordered_map<uint64_t, std::unique_ptr<Session>> sessions_;
    std::vector<std::unique_ptr<Session>> graveyard_;         // freed after each epoll batch
    std::vector<std::unique_ptr<Handle>> handle_graveyard_;  // stale upstream handles, same rule
    uint64_t next_id_ = 1;

    // counters
    uint64_t requests_total_ = 0;
    uint64_t responses_local_ = 0;
    uint64_t upstream_errors_ = 0;
    uint64_t client_cancels_ = 0;
    uint64_t connections_total_ = 0;
    uint64_t keepalive_reuses_ = 0;
    uint64_t retries_ = 0;
};

}  // namespace pg
