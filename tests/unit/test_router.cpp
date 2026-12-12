#include <map>
#include <string>
#include <vector>

#include "check.hpp"
#include "router.hpp"

using namespace pg;

static std::vector<Upstream> make(int n) {
    std::vector<Upstream> v(static_cast<std::size_t>(n));
    for (int i = 0; i < n; ++i) v[static_cast<std::size_t>(i)].name = "u" + std::to_string(i);
    return v;
}

static std::string chat(const std::string& system, const std::string& user) {
    return R"({"model":"m","messages":[{"role":"system","content":")" + system + R"("},{"role":"user","content":")" +
           user + R"("}]})";
}

static RouteContext ctx_for(const std::string& body) { return RouteContext{"POST", "/v1/chat/completions", body}; }

TEST(round_robin_cycles_evenly) {
    auto ups = make(3);
    RoundRobinPolicy p;
    std::map<int, int> hits;
    for (int i = 0; i < 300; ++i) hits[p.pick({}, ups).upstream]++;
    CHECK_EQ(hits[0], 100);
    CHECK_EQ(hits[1], 100);
    CHECK_EQ(hits[2], 100);
}

TEST(round_robin_skips_unhealthy) {
    auto ups = make(3);
    ups[1].healthy = false;
    RoundRobinPolicy p;
    for (int i = 0; i < 10; ++i) CHECK(p.pick({}, ups).upstream != 1);
    ups[0].healthy = ups[2].healthy = false;
    CHECK_EQ(p.pick({}, ups).upstream, -1);
}

TEST(least_inflight_prefers_idle_upstream) {
    auto ups = make(3);
    ups[0].inflight = 5;
    ups[1].inflight = 1;
    ups[2].inflight = 3;
    LeastInflightPolicy p;
    CHECK_EQ(p.pick({}, ups).upstream, 1);
}

TEST(least_inflight_spreads_ties) {
    auto ups = make(4);
    LeastInflightPolicy p;
    std::map<int, int> hits;
    for (int i = 0; i < 400; ++i) hits[p.pick({}, ups).upstream]++;  // all idle: must not pin upstream 0
    for (int i = 0; i < 4; ++i) CHECK_EQ(hits[i], 100);
}

TEST(least_inflight_balances_when_counting) {
    auto ups = make(3);
    LeastInflightPolicy p;
    for (int i = 0; i < 30; ++i) ups[static_cast<std::size_t>(p.pick({}, ups).upstream)].inflight++;
    CHECK_EQ(ups[0].inflight, 10u);
    CHECK_EQ(ups[1].inflight, 10u);
    CHECK_EQ(ups[2].inflight, 10u);
}

TEST(p2c_never_picks_the_busier_of_two_and_uses_everyone) {
    auto ups = make(2);
    ups[0].inflight = 7;
    PowerOfTwoPolicy p(1);
    for (int i = 0; i < 50; ++i) CHECK_EQ(p.pick({}, ups).upstream, 1);  // with 2 upstreams both are sampled
    auto many = make(5);
    std::map<int, int> hits;
    for (int i = 0; i < 1000; ++i) {
        int k = p.pick({}, many).upstream;
        hits[k]++;
        many[static_cast<std::size_t>(k)].inflight++;
        if (i % 3 == 0) many[static_cast<std::size_t>(i % 5)].inflight /= 2;  // some requests finish
    }
    for (int i = 0; i < 5; ++i) CHECK(hits[i] > 100);
}

TEST(p2c_handles_single_and_no_healthy) {
    auto ups = make(3);
    ups[0].healthy = ups[2].healthy = false;
    PowerOfTwoPolicy p;
    CHECK_EQ(p.pick({}, ups).upstream, 1);
    ups[1].healthy = false;
    CHECK_EQ(p.pick({}, ups).upstream, -1);
}

TEST(cache_aware_keeps_a_conversation_on_one_upstream) {
    auto ups = make(4);
    CacheAwareOptions o;
    o.block_chars = 16;
    CacheAwarePolicy p(4, o);
    const std::string sys(400, 's');
    auto first = p.pick(ctx_for(chat(sys, "question one")), ups);
    CHECK(first.reason == RouteReason::kCacheMiss);
    for (int turn = 0; turn < 10; ++turn) {
        auto d = p.pick(ctx_for(chat(sys, "question one and follow-up " + std::to_string(turn))), ups);
        CHECK_EQ(d.upstream, first.upstream);
        CHECK(d.reason == RouteReason::kCacheHit);
        CHECK(d.match_rate >= 0.5);
    }
}

TEST(cache_aware_spreads_unrelated_conversations) {
    auto ups = make(4);
    CacheAwareOptions o;
    o.block_chars = 16;
    CacheAwarePolicy p(4, o);
    std::map<int, int> hits;
    for (int c = 0; c < 8; ++c) {
        std::string sys(200, static_cast<char>('a' + c));  // distinct system prompts
        hits[p.pick(ctx_for(chat(sys, "hi")), ups).upstream]++;
    }
    for (int i = 0; i < 4; ++i) CHECK_EQ(hits[i], 2);  // new prefixes go to the emptiest cache
}

TEST(cache_aware_balances_when_overloaded) {
    auto ups = make(2);
    CacheAwareOptions o;
    o.block_chars = 16;
    o.balance_abs_threshold = 4;
    o.balance_rel_threshold = 1.5;
    CacheAwarePolicy p(2, o);
    const std::string sys(400, 'z');
    int home = p.pick(ctx_for(chat(sys, "q")), ups).upstream;
    ups[static_cast<std::size_t>(home)].inflight = 10;  // the cached upstream is swamped
    auto d = p.pick(ctx_for(chat(sys, "q2")), ups);
    CHECK(d.reason == RouteReason::kImbalanced);
    CHECK(d.upstream != home);
}

TEST(cache_aware_falls_back_without_prompt_and_skips_unhealthy) {
    auto ups = make(3);
    CacheAwarePolicy p(3, CacheAwareOptions{});
    auto d = p.pick(RouteContext{"GET", "/v1/models", ""}, ups);
    CHECK(d.reason == RouteReason::kNoPrompt);
    CHECK(d.upstream >= 0);
    CacheAwareOptions o;
    o.block_chars = 16;
    CacheAwarePolicy q(3, o);
    const std::string sys(400, 'h');
    int home = q.pick(ctx_for(chat(sys, "q")), ups).upstream;
    ups[static_cast<std::size_t>(home)].healthy = false;
    auto e = q.pick(ctx_for(chat(sys, "q again")), ups);
    CHECK(e.upstream != home && e.upstream >= 0);
}

TEST(policy_factory) {
    PolicyOptions o;
    for (const char* n : {"round_robin", "least_inflight", "p2c", "cache_aware"}) {
        o.name = n;
        CHECK(make_policy(o, 3) != nullptr);
    }
    o.name = "nope";
    CHECK(make_policy(o, 3) == nullptr);
}
