// Per-tenant admission control, modelled on Stripe's rate limiters and OpenAI's token budgets.
//
// A tenant is identified by its API key (Authorization: Bearer ...). Each tenant has up to three limits:
//   * request rate   token bucket of `burst` requests refilled at `rps` per second
//   * concurrency    at most `max_concurrent` requests in flight
//   * token budget   token bucket of `tokens_per_minute` refilled continuously
// The token budget is reserve-then-settle (like a card authorisation and capture): admission reserves the
// worst case (prompt estimate + max_tokens) and, when the response ends, the actual usage is settled and
// the difference returned. If a response used more than was reserved, the bucket goes negative (debt) and
// later requests wait until it refills. A limit of 0 means unlimited.
#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace pg {

// Continuous-refill token bucket. Time is passed in explicitly (seconds) so tests are deterministic.
class TokenBucket {
public:
    TokenBucket() = default;
    TokenBucket(double capacity, double refill_per_sec, double now);
    bool unlimited() const { return capacity_ <= 0; }
    bool try_take(double n, double now);
    void force_take(double n, double now);  // may go negative (debt)
    void give_back(double n, double now);   // capped at capacity
    double level(double now);
    // Seconds until `n` units would be available (0 if already available).
    double wait_for(double n, double now);
    double capacity() const { return capacity_; }

private:
    void refill(double now);
    double capacity_ = 0;
    double rate_ = 0;
    double level_ = 0;
    double last_ = 0;
};

struct TenantConfig {
    std::string name;
    std::string key;  // API key; empty for the default tenant
    double rps = 0;
    double burst = 0;  // defaults to max(1, rps)
    uint32_t max_concurrent = 0;
    uint64_t tokens_per_minute = 0;
};

struct Tenant {
    TenantConfig cfg;
    TokenBucket requests;
    TokenBucket tokens;
    uint32_t inflight = 0;
    uint64_t admitted = 0, rejected_rate = 0, rejected_concurrency = 0, rejected_tokens = 0;
    uint64_t tokens_reserved = 0, tokens_settled = 0, settled_estimated = 0;
};

enum class Reject : uint8_t { kNone, kUnauthorized, kRate, kConcurrency, kTokens, kTooLarge };

struct Admission {
    Tenant* tenant = nullptr;
    Reject reject = Reject::kNone;
    uint64_t reserved = 0;
    double retry_after_s = 0;
    std::string message;
};

class Limits {
public:
    // Loads tenants from a JSON file:
    // {"require_api_key": false, "default_max_tokens": 1024,
    //  "default": {"rps": 10, "max_concurrent": 8, "tokens_per_minute": 200000},
    //  "tenants": [{"name": "acme", "key": "sk-acme", "rps": 5, "burst": 10, ...}]}
    bool load_file(const std::string& path, std::string& err);
    bool load_json(std::string_view json, std::string& err, double now);
    // No config: one unlimited anonymous tenant, nothing is ever rejected.
    void use_unlimited(double now);

    // Find the tenant for an Authorization header value (may be empty).
    Tenant* resolve(std::optional<std::string_view> authorization);

    // Decide whether to admit a generation request needing up to `prompt_tokens` + `max_tokens`.
    // max_tokens == 0 means "not specified" (default_max_tokens is used).
    Admission admit(std::optional<std::string_view> authorization, uint64_t prompt_tokens, uint64_t max_tokens,
                    double now);
    // Admission for non-generation requests (only request rate and concurrency apply).
    Admission admit_plain(std::optional<std::string_view> authorization, double now);

    // Must be called exactly once per admitted request when it ends, with the tokens to charge.
    // `estimated` marks charges not reported by the upstream (counted separately in metrics).
    void settle(Tenant* t, uint64_t reserved, uint64_t charge, bool estimated, double now);

    std::string metrics_fields() const;
    bool enabled() const { return configured_; }
    uint64_t default_max_tokens() const { return default_max_tokens_; }
    const std::vector<std::unique_ptr<Tenant>>& tenants() const { return tenants_; }
    Tenant* find_by_name(std::string_view name);

private:
    Tenant* add(TenantConfig cfg, double now);
    Admission admit_impl(std::optional<std::string_view> authorization, uint64_t want_tokens, double now);

    std::vector<std::unique_ptr<Tenant>> tenants_;
    std::unordered_map<std::string, Tenant*> by_key_;
    Tenant* default_ = nullptr;
    bool require_api_key_ = false;
    bool configured_ = false;
    uint64_t default_max_tokens_ = 1024;
};

}  // namespace pg
