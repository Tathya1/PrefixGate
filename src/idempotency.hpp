// Idempotency keys with Stripe's semantics, scoped per tenant.
//
//   first request with a key      runs; the key is held "in flight" until the response is complete
//   same key while in flight      409 Conflict (the client must wait, not race)
//   same key after completion     the stored response is replayed (not re-run, not re-billed)
//   same key, different request   422: a key must not be reused for a different operation
//
// A result is stored only if the upstream produced a complete response that is not a server error, so a
// failed attempt can be retried with the same key. Keys expire after `ttl_s`; at most `max_keys` completed
// keys are kept (oldest evicted first); responses larger than `max_body` are not stored. Time is explicit.
#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <string>
#include <string_view>
#include <unordered_map>

namespace pg {

struct StoredResponse {
    int status = 0;
    std::string content_type;
    std::string body;  // decoded (no transfer framing)
};

class IdempotencyStore {
public:
    struct Options {
        double ttl_s = 24 * 3600;
        std::size_t max_keys = 100000;
        std::size_t max_body = 1 << 20;
    };
    enum class Outcome : uint8_t { kNew, kInFlight, kMismatch, kReplay };
    struct Lookup {
        Outcome outcome = Outcome::kNew;
        const StoredResponse* response = nullptr;  // kReplay only; valid until the store is modified
    };

    IdempotencyStore() = default;
    explicit IdempotencyStore(Options o) : opt_(o) {}

    static constexpr std::size_t kMaxKeyLength = 255;
    // Fingerprint of the operation: method, path and body.
    static uint64_t fingerprint(std::string_view method, std::string_view path, std::string_view body);

    Lookup begin(std::string_view scope, std::string_view key, uint64_t fp, double now);
    // Returns true if the response was stored (false: too large, or the key was not in flight).
    bool complete(std::string_view scope, std::string_view key, StoredResponse resp, double now);
    void abort(std::string_view scope, std::string_view key);
    // Re-insert a completed entry (write-ahead-log recovery). Ignored if already expired.
    void restore(std::string_view scope, std::string_view key, uint64_t fp, StoredResponse resp, double expires_at,
                 double now);
    void expire(double now);
    // Visits every completed, unexpired entry in expiry order (used to compact the write-ahead log).
    void for_each_completed(const std::function<void(std::string_view scope, std::string_view key, uint64_t fp,
                                                     double expires_at, const StoredResponse& resp)>& fn) const;

    std::size_t completed() const { return order_.size(); }
    std::size_t in_flight() const { return map_.size() - completed_live_; }
    double ttl() const { return opt_.ttl_s; }

    uint64_t replays = 0, conflicts = 0, mismatches = 0, stored = 0, too_large = 0;

private:
    struct Entry {
        uint64_t fp = 0;
        bool done = false;
        double expires_at = 0;
        StoredResponse resp;
    };
    static std::string full_key(std::string_view scope, std::string_view key);

    Options opt_;
    std::unordered_map<std::string, Entry> map_;
    std::deque<std::pair<double, std::string>> order_;  // completed keys by expiry (TTL is constant)
    std::size_t completed_live_ = 0;
};

}  // namespace pg
