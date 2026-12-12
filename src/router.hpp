// Upstream selection policies.
//
//   round_robin     baseline
//   least_inflight  fewest open requests
//   p2c             power of two choices: sample two upstreams, take the less loaded (Mitzenmacher)
//   cache_aware     route to the upstream most likely to hold the prompt's prefix in its KV cache,
//                   unless the pool is imbalanced, in which case balance load (SGLang router's policy)
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "prefix_index.hpp"

namespace pg {

struct Upstream {
    std::string name;  // "host:port" as given on the command line
    std::string host;
    uint16_t port = 0;
    bool healthy = true;

    // Live counters (single-threaded event loop, so plain integers are fine).
    uint32_t inflight = 0;
    uint64_t requests = 0;
    uint64_t failures = 0;
};

// What a policy may look at when choosing. Kept small and copy-free.
struct RouteContext {
    std::string_view method;
    std::string_view path;
    std::string_view body;               // raw JSON body
    const std::string* prompt = nullptr;  // prompt text if the caller already extracted it (saves a parse)
};

// Why a policy chose what it chose (exposed in /metrics and the access log).
enum class RouteReason : uint8_t { kLoad, kCacheHit, kCacheMiss, kNoPrompt, kImbalanced };
std::string_view to_string(RouteReason r);

struct Decision {
    int upstream = -1;  // -1: no healthy upstream
    RouteReason reason = RouteReason::kLoad;
    double match_rate = 0.0;  // fraction of prompt blocks believed cached on the chosen upstream
};

class Policy {
public:
    virtual ~Policy() = default;
    virtual Decision pick(const RouteContext& ctx, const std::vector<Upstream>& ups) = 0;
    virtual std::string_view name() const = 0;
    // Upstream `idx` went away or restarted: forget any state about it.
    virtual void upstream_reset(std::size_t /*idx*/) {}
    // Extra JSON object fields for /metrics, e.g. "\"cache_hits\":3". Empty if none.
    virtual std::string metrics_fields() const { return {}; }
};

class RoundRobinPolicy final : public Policy {
public:
    Decision pick(const RouteContext& ctx, const std::vector<Upstream>& ups) override;
    std::string_view name() const override { return "round_robin"; }

private:
    std::size_t next_ = 0;
};

// Picks the healthy upstream with the fewest in-flight requests; ties broken round-robin
// so equal load spreads evenly instead of always hitting upstream 0.
class LeastInflightPolicy final : public Policy {
public:
    Decision pick(const RouteContext& ctx, const std::vector<Upstream>& ups) override;
    std::string_view name() const override { return "least_inflight"; }

private:
    std::size_t tiebreak_ = 0;
};

// Two random healthy upstreams, the less loaded wins. O(1) per decision and avoids the herd
// behaviour of a strict least-loaded rule when many gateways share stale load information.
class PowerOfTwoPolicy final : public Policy {
public:
    explicit PowerOfTwoPolicy(uint64_t seed = 0x9e3779b9) : rng_(seed) {}
    Decision pick(const RouteContext& ctx, const std::vector<Upstream>& ups) override;
    std::string_view name() const override { return "p2c"; }

private:
    std::mt19937_64 rng_;
};

struct CacheAwareOptions {
    std::size_t block_chars = 64;             // ~16 tokens of English text per block
    std::size_t capacity_blocks = 1 << 16;    // per upstream; approximates its KV cache size
    double cache_threshold = 0.5;             // min matched fraction to follow the cache
    uint32_t balance_abs_threshold = 32;      // imbalanced if max-min load exceeds this ...
    double balance_rel_threshold = 1.0001;    // ... and max load > rel * min load
};

class CacheAwarePolicy final : public Policy {
public:
    CacheAwarePolicy(std::size_t num_upstreams, CacheAwareOptions opts);
    Decision pick(const RouteContext& ctx, const std::vector<Upstream>& ups) override;
    std::string_view name() const override { return "cache_aware"; }
    void upstream_reset(std::size_t idx) override { index_.clear_upstream(idx); }
    std::string metrics_fields() const override;

    const PrefixIndex& index() const { return index_; }

private:
    int least_loaded(const std::vector<Upstream>& ups);

    CacheAwareOptions opts_;
    PrefixIndex index_;
    uint64_t clock_ = 0;
    std::size_t tiebreak_ = 0;
    uint64_t n_cache_hit_ = 0, n_cache_miss_ = 0, n_imbalanced_ = 0, n_no_prompt_ = 0;
};

struct PolicyOptions {
    std::string name = "round_robin";
    CacheAwareOptions cache;
    uint64_t seed = 0x9e3779b9;
};

std::unique_ptr<Policy> make_policy(const PolicyOptions& opts, std::size_t num_upstreams);

}  // namespace pg
