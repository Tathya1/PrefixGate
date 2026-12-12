#include "router.hpp"

#include <algorithm>
#include <limits>

#include "prompt.hpp"

namespace pg {

std::string_view to_string(RouteReason r) {
    switch (r) {
        case RouteReason::kLoad: return "load";
        case RouteReason::kCacheHit: return "cache_hit";
        case RouteReason::kCacheMiss: return "cache_miss";
        case RouteReason::kNoPrompt: return "no_prompt";
        case RouteReason::kImbalanced: return "imbalanced";
    }
    return "?";
}

Decision RoundRobinPolicy::pick(const RouteContext&, const std::vector<Upstream>& ups) {
    const std::size_t n = ups.size();
    for (std::size_t i = 0; i < n; ++i) {
        std::size_t idx = (next_ + i) % n;
        if (ups[idx].healthy) {
            next_ = idx + 1;
            return {static_cast<int>(idx), RouteReason::kLoad, 0.0};
        }
    }
    return {};
}

namespace {
// Healthy upstream with the fewest in-flight requests, scanning from `start` so ties rotate.
int least_inflight_from(const std::vector<Upstream>& ups, std::size_t start) {
    const std::size_t n = ups.size();
    int best = -1;
    uint32_t best_load = std::numeric_limits<uint32_t>::max();
    for (std::size_t i = 0; i < n; ++i) {
        std::size_t idx = (start + i) % n;
        if (!ups[idx].healthy) continue;
        if (ups[idx].inflight < best_load) {
            best_load = ups[idx].inflight;
            best = static_cast<int>(idx);
        }
    }
    return best;
}
}  // namespace

Decision LeastInflightPolicy::pick(const RouteContext&, const std::vector<Upstream>& ups) {
    int best = least_inflight_from(ups, tiebreak_);
    if (best >= 0) tiebreak_ = static_cast<std::size_t>(best) + 1;
    return {best, RouteReason::kLoad, 0.0};
}

Decision PowerOfTwoPolicy::pick(const RouteContext&, const std::vector<Upstream>& ups) {
    std::vector<int> healthy;
    healthy.reserve(ups.size());
    for (std::size_t i = 0; i < ups.size(); ++i)
        if (ups[i].healthy) healthy.push_back(static_cast<int>(i));
    if (healthy.empty()) return {};
    if (healthy.size() == 1) return {healthy[0], RouteReason::kLoad, 0.0};
    std::uniform_int_distribution<std::size_t> d(0, healthy.size() - 1);
    std::size_t a = d(rng_), b = d(rng_);
    while (b == a) b = d(rng_);
    int ia = healthy[a], ib = healthy[b];
    int pick = ups[static_cast<std::size_t>(ia)].inflight <= ups[static_cast<std::size_t>(ib)].inflight ? ia : ib;
    return {pick, RouteReason::kLoad, 0.0};
}

CacheAwarePolicy::CacheAwarePolicy(std::size_t num_upstreams, CacheAwareOptions opts)
    : opts_(opts), index_(num_upstreams, opts.capacity_blocks) {}

int CacheAwarePolicy::least_loaded(const std::vector<Upstream>& ups) {
    int best = least_inflight_from(ups, tiebreak_);
    if (best >= 0) tiebreak_ = static_cast<std::size_t>(best) + 1;
    return best;
}

Decision CacheAwarePolicy::pick(const RouteContext& ctx, const std::vector<Upstream>& ups) {
    // 1. Load picture over healthy upstreams.
    uint32_t lo = std::numeric_limits<uint32_t>::max(), hi = 0;
    bool any = false;
    for (const auto& u : ups) {
        if (!u.healthy) continue;
        any = true;
        lo = std::min(lo, u.inflight);
        hi = std::max(hi, u.inflight);
    }
    if (!any) return {};

    std::string extracted;
    if (!ctx.prompt) extracted = extract_prompt_text(ctx.path, ctx.body);
    const std::string_view text = ctx.prompt ? std::string_view(*ctx.prompt) : std::string_view(extracted);
    const auto blocks = chain_hash_blocks(text, opts_.block_chars);
    const auto depth = blocks.empty() ? std::vector<uint32_t>(ups.size(), 0) : index_.match(blocks);
    ++clock_;

    const bool imbalanced = (hi - lo) > opts_.balance_abs_threshold &&
                            static_cast<double>(hi) > opts_.balance_rel_threshold * static_cast<double>(lo);
    Decision d;
    if (imbalanced) {
        // Following the cache would pile more work onto an overloaded replica.
        d.upstream = least_loaded(ups);
        d.reason = RouteReason::kImbalanced;
        ++n_imbalanced_;
    } else if (blocks.empty()) {
        d.upstream = least_loaded(ups);
        d.reason = RouteReason::kNoPrompt;
        ++n_no_prompt_;
    } else {
        // 2. Longest cached prefix among healthy upstreams; ties go to the less loaded one.
        int best = -1;
        for (std::size_t i = 0; i < ups.size(); ++i) {
            if (!ups[i].healthy) continue;
            auto b = static_cast<std::size_t>(best);
            if (best < 0 || depth[i] > depth[b] || (depth[i] == depth[b] && ups[i].inflight < ups[b].inflight))
                best = static_cast<int>(i);
        }
        const double rate = static_cast<double>(depth[static_cast<std::size_t>(best)]) /
                            static_cast<double>(blocks.size());
        if (rate > 0.0 && rate >= opts_.cache_threshold) {
            d.upstream = best;
            d.reason = RouteReason::kCacheHit;
            ++n_cache_hit_;
        } else {
            // 3. No useful cache anywhere: prefer the least loaded upstream, and among equals the one
            //    holding the least cached data (most free KV cache). This spreads new conversations.
            int pick = -1;
            for (std::size_t i = 0; i < ups.size(); ++i) {
                if (!ups[i].healthy) continue;
                auto p = static_cast<std::size_t>(pick);
                if (pick < 0 || ups[i].inflight < ups[p].inflight ||
                    (ups[i].inflight == ups[p].inflight && index_.blocks_held(i) < index_.blocks_held(p)))
                    pick = static_cast<int>(i);
            }
            d.upstream = pick;
            d.reason = RouteReason::kCacheMiss;
            ++n_cache_miss_;
        }
    }
    if (d.upstream >= 0 && !blocks.empty()) {
        const auto u = static_cast<std::size_t>(d.upstream);
        d.match_rate = static_cast<double>(depth[u]) / static_cast<double>(blocks.size());
        // 4. Whoever serves the request will cache its prefix.
        index_.insert(blocks, u, clock_);
    }
    return d;
}

std::string CacheAwarePolicy::metrics_fields() const {
    return "\"cache_hit_routes\":" + std::to_string(n_cache_hit_) + ",\"cache_miss_routes\":" +
           std::to_string(n_cache_miss_) + ",\"imbalanced_routes\":" + std::to_string(n_imbalanced_) +
           ",\"no_prompt_routes\":" + std::to_string(n_no_prompt_) + ",\"prefix_nodes\":" +
           std::to_string(index_.node_count()) + ",\"prefix_evictions\":" + std::to_string(index_.evictions());
}

std::unique_ptr<Policy> make_policy(const PolicyOptions& opts, std::size_t num_upstreams) {
    if (opts.name == "round_robin") return std::make_unique<RoundRobinPolicy>();
    if (opts.name == "least_inflight") return std::make_unique<LeastInflightPolicy>();
    if (opts.name == "p2c") return std::make_unique<PowerOfTwoPolicy>(opts.seed);
    if (opts.name == "cache_aware") return std::make_unique<CacheAwarePolicy>(num_upstreams, opts.cache);
    return nullptr;
}

}  // namespace pg
