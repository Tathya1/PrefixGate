#include <string>
#include <vector>

#include "check.hpp"
#include "idempotency.hpp"

using namespace pg;
using Outcome = IdempotencyStore::Outcome;

static StoredResponse resp(int status, const std::string& body) { return {status, "application/json", body}; }

TEST(first_use_runs_then_replays) {
    IdempotencyStore st;
    auto fp = IdempotencyStore::fingerprint("POST", "/v1/chat/completions", "{\"a\":1}");
    CHECK(st.begin("acme", "k1", fp, 0).outcome == Outcome::kNew);
    CHECK(st.complete("acme", "k1", resp(200, "result"), 1));
    auto l = st.begin("acme", "k1", fp, 2);
    CHECK(l.outcome == Outcome::kReplay);
    CHECK(l.response && l.response->body == "result" && l.response->status == 200);
    CHECK_EQ(st.replays, 1u);
}

TEST(concurrent_duplicate_conflicts) {
    IdempotencyStore st;
    CHECK(st.begin("acme", "k", 1, 0).outcome == Outcome::kNew);
    CHECK(st.begin("acme", "k", 1, 0).outcome == Outcome::kInFlight);
    CHECK_EQ(st.conflicts, 1u);
}

TEST(reuse_with_different_body_is_rejected) {
    IdempotencyStore st;
    auto a = IdempotencyStore::fingerprint("POST", "/p", "{\"n\":1}");
    auto b = IdempotencyStore::fingerprint("POST", "/p", "{\"n\":2}");
    CHECK(a != b);
    st.begin("t", "k", a, 0);
    st.complete("t", "k", resp(200, "x"), 0);
    CHECK(st.begin("t", "k", b, 1).outcome == Outcome::kMismatch);
}

TEST(fingerprint_separates_fields) {
    CHECK(IdempotencyStore::fingerprint("POST", "/ab", "c") != IdempotencyStore::fingerprint("POST", "/a", "bc"));
}

TEST(keys_are_scoped_per_tenant) {
    IdempotencyStore st;
    st.begin("acme", "k", 1, 0);
    st.complete("acme", "k", resp(200, "acme's"), 0);
    CHECK(st.begin("globex", "k", 1, 0).outcome == Outcome::kNew);  // same key, other tenant
}

TEST(abort_releases_key_for_a_retry) {
    IdempotencyStore st;
    st.begin("t", "k", 1, 0);
    st.abort("t", "k");
    CHECK(st.begin("t", "k", 1, 0).outcome == Outcome::kNew);
    st.complete("t", "k", resp(200, "ok"), 0);
    st.abort("t", "k");  // abort never removes a completed result
    CHECK(st.begin("t", "k", 1, 0).outcome == Outcome::kReplay);
}

TEST(keys_expire_after_ttl) {
    IdempotencyStore::Options o;
    o.ttl_s = 10;
    IdempotencyStore st(o);
    st.begin("t", "k", 1, 0);
    st.complete("t", "k", resp(200, "ok"), 0);
    CHECK(st.begin("t", "k", 1, 9.9).outcome == Outcome::kReplay);
    CHECK(st.begin("t", "k", 1, 10.0).outcome == Outcome::kNew);  // expired: runs again
}

TEST(capacity_evicts_oldest_completed_never_in_flight) {
    IdempotencyStore::Options o;
    o.max_keys = 2;
    IdempotencyStore st(o);
    st.begin("t", "inflight", 1, 0);
    for (int i = 0; i < 3; ++i) {
        std::string k = "k" + std::to_string(i);
        st.begin("t", k, 1, i);
        st.complete("t", k, resp(200, k), i);
    }
    CHECK_EQ(st.completed(), 2u);
    CHECK(st.begin("t", "k0", 1, 5).outcome == Outcome::kNew);  // evicted
    CHECK(st.begin("t", "k2", 1, 5).outcome == Outcome::kReplay);
    CHECK(st.begin("t", "inflight", 1, 5).outcome == Outcome::kInFlight);  // never evicted
}

TEST(oversized_responses_are_not_stored) {
    IdempotencyStore::Options o;
    o.max_body = 4;
    IdempotencyStore st(o);
    st.begin("t", "k", 1, 0);
    CHECK(!st.complete("t", "k", resp(200, "too long"), 0));
    CHECK(st.begin("t", "k", 1, 0).outcome == Outcome::kNew);
    CHECK_EQ(st.too_large, 1u);
}

TEST(restore_rebuilds_completed_entries) {
    IdempotencyStore st;
    st.restore("t", "old", 1, resp(200, "gone"), 5.0, 10.0);  // already expired
    st.restore("t", "k", 7, resp(201, "kept"), 100.0, 10.0);
    CHECK(st.begin("t", "old", 1, 10).outcome == Outcome::kNew);
    auto l = st.begin("t", "k", 7, 10);
    CHECK(l.outcome == Outcome::kReplay && l.response->status == 201);
    CHECK(st.begin("t", "k", 7, 100).outcome == Outcome::kNew);  // restored expiry is honoured
}

TEST(for_each_completed_lists_live_results_in_expiry_order) {
    IdempotencyStore st(IdempotencyStore::Options{10, 100, 1 << 20});
    st.begin("a", "k1", 1, 0);
    st.complete("a", "k1", StoredResponse{200, "application/json", "one"}, 0);
    st.begin("b", "k2", 2, 1);
    st.complete("b", "k2", StoredResponse{201, "text/plain", "two"}, 1);
    st.begin("a", "running", 3, 2);  // in flight: not a result yet
    std::vector<std::string> seen;
    st.for_each_completed([&](std::string_view scope, std::string_view key, uint64_t fp, double exp,
                              const StoredResponse& r) {
        seen.push_back(std::string(scope) + "/" + std::string(key) + "/" + std::to_string(fp) + "/" +
                       std::to_string(static_cast<int>(exp)) + "/" + r.body);
    });
    CHECK_EQ(seen.size(), 2u);
    if (seen.size() == 2) {
        CHECK_EQ(seen[0], std::string("a/k1/1/10/one"));
        CHECK_EQ(seen[1], std::string("b/k2/2/11/two"));
    }
    st.expire(10.5);  // k1 expired
    std::size_t n = 0;
    st.for_each_completed([&](std::string_view, std::string_view, uint64_t, double, const StoredResponse&) { ++n; });
    CHECK_EQ(n, 1u);
}
