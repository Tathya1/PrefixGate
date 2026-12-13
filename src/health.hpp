// Upstream health: active probes plus passive outlier ejection (the two mechanisms Envoy combines).
//
// Active: the gateway periodically sends GET <path> to each upstream. `unhealthy_threshold` consecutive
// failed probes mark it down; `healthy_threshold` consecutive successes bring it back.
// Passive: real traffic is evidence too. `eject_after` consecutive request failures (connect errors,
// timeouts, 502/503/504) eject the upstream for base_ejection * 2^(times ejected before), capped at
// max_ejection. A successful request resets the failure streak and the backoff.
//
// Pure state machine with explicit time (seconds), so it is unit-testable without sockets.
#pragma once

#include <cstdint>

namespace pg {

struct HealthOptions {
    double interval_s = 5.0;  // 0 disables active checks
    double timeout_s = 1.0;
    uint32_t unhealthy_threshold = 2;
    uint32_t healthy_threshold = 2;
    uint32_t eject_after = 3;  // 0 disables passive ejection
    double base_ejection_s = 5.0;
    double max_ejection_s = 60.0;
};

class HealthState {
public:
    explicit HealthState(const HealthOptions& o) : opt_(&o) {}

    void on_probe(bool ok);
    void on_request(bool ok, double now);
    bool available(double now) const { return probe_healthy_ && now >= ejected_until_; }

    bool probe_healthy() const { return probe_healthy_; }
    bool ejected(double now) const { return now < ejected_until_; }
    uint32_t ejections() const { return ejections_; }
    uint64_t probe_failures() const { return probe_failures_; }

private:
    const HealthOptions* opt_;
    bool probe_healthy_ = true;  // optimistic until probes say otherwise
    uint32_t probe_ok_streak_ = 0;
    uint32_t probe_fail_streak_ = 0;
    uint64_t probe_failures_ = 0;
    uint32_t request_fail_streak_ = 0;
    uint32_t backoff_level_ = 0;  // how many times ejected since the last success
    uint32_t ejections_ = 0;
    double ejected_until_ = 0;
};

}  // namespace pg
