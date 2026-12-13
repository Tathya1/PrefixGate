#include "health.hpp"

#include <algorithm>
#include <cmath>

namespace pg {

void HealthState::on_probe(bool ok) {
    if (ok) {
        probe_fail_streak_ = 0;
        ++probe_ok_streak_;
        if (!probe_healthy_ && probe_ok_streak_ >= opt_->healthy_threshold) probe_healthy_ = true;
    } else {
        ++probe_failures_;
        probe_ok_streak_ = 0;
        ++probe_fail_streak_;
        if (probe_healthy_ && probe_fail_streak_ >= opt_->unhealthy_threshold) probe_healthy_ = false;
    }
}

void HealthState::on_request(bool ok, double now) {
    if (ok) {
        request_fail_streak_ = 0;
        backoff_level_ = 0;
        return;
    }
    ++request_fail_streak_;
    if (opt_->eject_after == 0 || request_fail_streak_ < opt_->eject_after || now < ejected_until_) return;
    double d = std::min(opt_->max_ejection_s, opt_->base_ejection_s * std::pow(2.0, backoff_level_));
    ejected_until_ = now + d;
    ++backoff_level_;
    ++ejections_;
    request_fail_streak_ = 0;  // the next streak after the ejection ends starts fresh
}

}  // namespace pg
