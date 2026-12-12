#include <cmath>
#include <string>

#include "check.hpp"
#include "limits.hpp"

using namespace pg;

static const char* kCfg = R"({
  "require_api_key": false,
  "default_max_tokens": 100,
  "default": {"rps": 1000},
  "tenants": [
    {"name": "acme", "key": "sk-acme", "rps": 2, "burst": 2},
    {"name": "solo", "key": "sk-solo", "max_concurrent": 1},
    {"name": "tok", "key": "sk-tok", "tokens_per_minute": 600}
  ]})";

static Limits loaded() {
    Limits l;
    std::string err;
    bool ok = l.load_json(kCfg, err, 0.0);
    CHECK(ok);
    if (!ok) std::cerr << "    " << err << '\n';
    return l;
}

TEST(token_bucket_refills_continuously) {
    TokenBucket b(10, 5, 0.0);  // 10 capacity, 5/s
    CHECK(b.try_take(10, 0.0));
    CHECK(!b.try_take(1, 0.0));
    CHECK(std::abs(b.wait_for(5, 0.0) - 1.0) < 1e-9);
    CHECK(b.try_take(5, 1.0));
    CHECK(std::abs(b.level(100.0) - 10.0) < 1e-9);  // capped at capacity
}

TEST(token_bucket_debt_delays_future_takes) {
    TokenBucket b(10, 1, 0.0);
    b.force_take(15, 0.0);  // -5
    CHECK(std::abs(b.level(0.0) + 5.0) < 1e-9);
    CHECK(std::abs(b.wait_for(1, 0.0) - 6.0) < 1e-9);
}

TEST(resolves_tenants_by_bearer_key) {
    auto l = loaded();
    CHECK(l.resolve(std::string_view("Bearer sk-acme"))->cfg.name == "acme");
    CHECK(l.resolve(std::string_view("bearer   sk-acme"))->cfg.name == "acme");
    CHECK(l.resolve(std::string_view("Bearer nope"))->cfg.name == "default");
    CHECK(l.resolve(std::nullopt)->cfg.name == "default");
}

TEST(require_api_key_rejects_unknown) {
    Limits l;
    std::string err;
    CHECK(l.load_json(R"({"require_api_key": true, "tenants": [{"name":"a","key":"k"}]})", err, 0));
    auto a = l.admit_plain(std::string_view("Bearer wrong"), 0);
    CHECK(a.reject == Reject::kUnauthorized);
    CHECK(l.admit_plain(std::string_view("Bearer k"), 0).reject == Reject::kNone);
}

TEST(request_rate_limit_with_retry_after) {
    auto l = loaded();
    auto key = std::string_view("Bearer sk-acme");
    CHECK(l.admit_plain(key, 0).reject == Reject::kNone);
    CHECK(l.admit_plain(key, 0).reject == Reject::kNone);  // burst 2
    auto a = l.admit_plain(key, 0);
    CHECK(a.reject == Reject::kRate);
    CHECK(std::abs(a.retry_after_s - 0.5) < 1e-9);  // 2 rps
    CHECK(l.admit_plain(key, 0.5).reject == Reject::kNone);
}

TEST(concurrency_limit_released_by_settle) {
    auto l = loaded();
    auto key = std::string_view("Bearer sk-solo");
    auto a = l.admit_plain(key, 0);
    CHECK(a.reject == Reject::kNone);
    CHECK(l.admit_plain(key, 0).reject == Reject::kConcurrency);
    l.settle(a.tenant, a.reserved, 0, false, 0);
    CHECK(l.admit_plain(key, 0).reject == Reject::kNone);
}

TEST(token_budget_reserves_then_settles) {
    auto l = loaded();
    auto key = std::string_view("Bearer sk-tok");
    // 600 tokens/minute = 10/s. Reserve prompt 50 + max_tokens 200 = 250.
    auto a = l.admit(key, 50, 200, 0);
    CHECK(a.reject == Reject::kNone);
    CHECK_EQ(a.reserved, 250u);
    auto b = l.admit(key, 50, 200, 0);  // 350 left
    CHECK(b.reject == Reject::kNone);
    auto c = l.admit(key, 50, 200, 0);  // 100 left < 250
    CHECK(c.reject == Reject::kTokens);
    CHECK(std::abs(c.retry_after_s - 15.0) < 1e-6);
    // The first request really used 70 tokens: 180 come back, so the third now fits.
    l.settle(a.tenant, a.reserved, 70, false, 0);
    CHECK(l.admit(key, 50, 200, 0).reject == Reject::kNone);
    Tenant* t = l.find_by_name("tok");
    CHECK_EQ(t->tokens_settled, 70u);
}

TEST(token_budget_charges_overruns_as_debt) {
    auto l = loaded();
    auto key = std::string_view("Bearer sk-tok");
    auto a = l.admit(key, 10, 10, 0);   // reserve 20
    l.settle(a.tenant, a.reserved, 590, false, 0);  // actually used 590: bucket now at 10
    auto b = l.admit(key, 10, 10, 0);
    CHECK(b.reject == Reject::kTokens);
    CHECK(std::abs(b.retry_after_s - 1.0) < 1e-6);
}

TEST(default_max_tokens_and_too_large) {
    auto l = loaded();
    auto key = std::string_view("Bearer sk-tok");
    auto a = l.admit(key, 10, 0, 0);  // max_tokens absent -> default 100
    CHECK_EQ(a.reserved, 110u);
    auto big = l.admit(key, 1000, 10, 0);  // can never fit in a 600/minute budget
    CHECK(big.reject == Reject::kTooLarge);
}

TEST(rejection_consumes_nothing) {
    auto l = loaded();
    auto key = std::string_view("Bearer sk-solo");
    auto a = l.admit_plain(key, 0);
    for (int i = 0; i < 5; ++i) CHECK(l.admit_plain(key, 0).reject == Reject::kConcurrency);
    l.settle(a.tenant, 0, 0, false, 0);
    CHECK_EQ(a.tenant->inflight, 0u);
    CHECK_EQ(a.tenant->admitted, 1u);
}

TEST(bad_configs_are_rejected) {
    Limits l;
    std::string err;
    CHECK(!l.load_json("[]", err, 0));
    CHECK(!l.load_json(R"({"tenants": [{"name": "x"}]})", err, 0));  // no key
    CHECK(!l.load_json(R"({"tenants": [{"key": "a"}, {"key": "a"}]})", err, 0));  // duplicate key
    CHECK(!l.load_json(R"({"tenants": {"key": "a"}})", err, 0));
    CHECK(!l.load_json(R"({"tenants": [{"key": "a", "rps": "fast"}]})", err, 0));  // wrong type
}
