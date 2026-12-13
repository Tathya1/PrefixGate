#include "check.hpp"
#include "health.hpp"

using namespace pg;

TEST(probes_need_consecutive_failures_and_successes) {
    HealthOptions o;
    HealthState h(o);
    CHECK(h.available(0));
    h.on_probe(false);
    CHECK(h.available(0));  // one failure is not enough
    h.on_probe(true);
    h.on_probe(false);
    CHECK(h.available(0));  // streak was broken
    h.on_probe(false);
    CHECK(!h.available(0));
    h.on_probe(true);
    CHECK(!h.available(0));  // needs 2 successes to come back
    h.on_probe(true);
    CHECK(h.available(0));
    CHECK_EQ(h.probe_failures(), 3u);
}

TEST(passive_ejection_with_exponential_backoff) {
    HealthOptions o;  // eject after 3, base 5 s, max 60 s
    HealthState h(o);
    for (int i = 0; i < 3; ++i) h.on_request(false, 0);
    CHECK(!h.available(0));
    CHECK(h.ejected(4.9));
    CHECK(h.available(5.0));
    for (int i = 0; i < 3; ++i) h.on_request(false, 6.0);  // fails again after coming back
    CHECK(h.ejected(15.9));                                 // 10 s this time
    CHECK(h.available(16.0));
    CHECK_EQ(h.ejections(), 2u);
}

TEST(success_resets_streak_and_backoff) {
    HealthOptions o;
    HealthState h(o);
    h.on_request(false, 0);
    h.on_request(false, 0);
    h.on_request(true, 0);
    h.on_request(false, 0);
    h.on_request(false, 0);
    CHECK(h.available(0));  // streak restarted after the success
    h.on_request(false, 0);
    CHECK(h.ejected(4.9));  // base duration again
    h.on_request(true, 6.0);
    for (int i = 0; i < 3; ++i) h.on_request(false, 7.0);
    CHECK(h.ejected(11.9) && h.available(12.0));  // backoff level was reset by the success
}

TEST(backoff_is_capped) {
    HealthOptions o;
    o.max_ejection_s = 12;
    HealthState h(o);
    double t = 0;
    for (int round = 0; round < 6; ++round) {
        for (int i = 0; i < 3; ++i) h.on_request(false, t);
        t += 1000;
    }
    for (int i = 0; i < 3; ++i) h.on_request(false, t);
    CHECK(h.ejected(t + 11.9));
    CHECK(h.available(t + 12.0));
}

TEST(failures_during_ejection_do_not_extend_it) {
    HealthOptions o;
    HealthState h(o);
    for (int i = 0; i < 3; ++i) h.on_request(false, 0);
    for (int i = 0; i < 10; ++i) h.on_request(false, 1.0);  // in-flight requests failing late
    CHECK(h.available(5.0));
    CHECK_EQ(h.ejections(), 1u);
}

TEST(passive_ejection_can_be_disabled) {
    HealthOptions o;
    o.eject_after = 0;
    HealthState h(o);
    for (int i = 0; i < 50; ++i) h.on_request(false, 0);
    CHECK(h.available(0));
}
