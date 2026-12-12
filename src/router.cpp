#include "router.hpp"

#include <limits>

namespace pg {

int RoundRobinPolicy::pick(const RouteContext&, const std::vector<Upstream>& ups) {
    const std::size_t n = ups.size();
    for (std::size_t i = 0; i < n; ++i) {
        std::size_t idx = (next_ + i) % n;
        if (ups[idx].healthy) {
            next_ = idx + 1;
            return static_cast<int>(idx);
        }
    }
    return -1;
}

int LeastInflightPolicy::pick(const RouteContext&, const std::vector<Upstream>& ups) {
    const std::size_t n = ups.size();
    int best = -1;
    uint32_t best_load = std::numeric_limits<uint32_t>::max();
    for (std::size_t i = 0; i < n; ++i) {
        std::size_t idx = (tiebreak_ + i) % n;
        if (!ups[idx].healthy) continue;
        if (ups[idx].inflight < best_load) {
            best_load = ups[idx].inflight;
            best = static_cast<int>(idx);
        }
    }
    if (best >= 0) tiebreak_ = static_cast<std::size_t>(best) + 1;
    return best;
}

std::unique_ptr<Policy> make_policy(std::string_view name) {
    if (name == "round_robin") return std::make_unique<RoundRobinPolicy>();
    if (name == "least_inflight") return std::make_unique<LeastInflightPolicy>();
    return nullptr;
}

}  // namespace pg
