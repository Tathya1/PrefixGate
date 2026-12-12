#include <map>
#include <vector>

#include "check.hpp"
#include "router.hpp"

using namespace pg;

static std::vector<Upstream> make(int n) {
    std::vector<Upstream> v(static_cast<std::size_t>(n));
    for (int i = 0; i < n; ++i) v[static_cast<std::size_t>(i)].name = "u" + std::to_string(i);
    return v;
}

TEST(round_robin_cycles_evenly) {
    auto ups = make(3);
    RoundRobinPolicy p;
    std::map<int, int> hits;
    for (int i = 0; i < 300; ++i) hits[p.pick({}, ups)]++;
    CHECK_EQ(hits[0], 100);
    CHECK_EQ(hits[1], 100);
    CHECK_EQ(hits[2], 100);
}

TEST(round_robin_skips_unhealthy) {
    auto ups = make(3);
    ups[1].healthy = false;
    RoundRobinPolicy p;
    for (int i = 0; i < 10; ++i) CHECK(p.pick({}, ups) != 1);
    ups[0].healthy = ups[2].healthy = false;
    CHECK_EQ(p.pick({}, ups), -1);
}

TEST(least_inflight_prefers_idle_upstream) {
    auto ups = make(3);
    ups[0].inflight = 5;
    ups[1].inflight = 1;
    ups[2].inflight = 3;
    LeastInflightPolicy p;
    CHECK_EQ(p.pick({}, ups), 1);
}

TEST(least_inflight_spreads_ties) {
    auto ups = make(4);
    LeastInflightPolicy p;
    std::map<int, int> hits;
    for (int i = 0; i < 400; ++i) hits[p.pick({}, ups)]++;  // all idle: must not pin upstream 0
    for (int i = 0; i < 4; ++i) CHECK_EQ(hits[i], 100);
}

TEST(least_inflight_balances_when_counting) {
    auto ups = make(3);
    LeastInflightPolicy p;
    for (int i = 0; i < 30; ++i) {
        int k = p.pick({}, ups);
        ups[static_cast<std::size_t>(k)].inflight++;  // simulate requests that never finish
    }
    CHECK_EQ(ups[0].inflight, 10u);
    CHECK_EQ(ups[1].inflight, 10u);
    CHECK_EQ(ups[2].inflight, 10u);
}

TEST(policy_factory) {
    CHECK(make_policy("round_robin") != nullptr);
    CHECK(make_policy("least_inflight") != nullptr);
    CHECK(make_policy("nope") == nullptr);
}
