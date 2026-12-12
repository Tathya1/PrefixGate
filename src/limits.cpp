#include "limits.hpp"

#include <algorithm>
#include <cmath>
#include <fstream>
#include <nlohmann/json.hpp>
#include <sstream>

#include "http.hpp"

namespace pg {

// ---------------------------------------------------------------- TokenBucket

TokenBucket::TokenBucket(double capacity, double refill_per_sec, double now)
    : capacity_(capacity), rate_(refill_per_sec), level_(capacity), last_(now) {}

void TokenBucket::refill(double now) {
    if (now > last_) {
        level_ = std::min(capacity_, level_ + (now - last_) * rate_);
        last_ = now;
    }
}

bool TokenBucket::try_take(double n, double now) {
    if (unlimited()) return true;
    refill(now);
    if (level_ + 1e-9 < n) return false;
    level_ -= n;
    return true;
}

void TokenBucket::force_take(double n, double now) {
    if (unlimited()) return;
    refill(now);
    level_ -= n;
}

void TokenBucket::give_back(double n, double now) {
    if (unlimited()) return;
    refill(now);
    level_ = std::min(capacity_, level_ + n);
}

double TokenBucket::level(double now) {
    if (unlimited()) return 0;
    refill(now);
    return level_;
}

double TokenBucket::wait_for(double n, double now) {
    if (unlimited()) return 0;
    refill(now);
    if (level_ + 1e-9 >= n) return 0;
    if (rate_ <= 0) return 1e9;
    return (n - level_) / rate_;
}

// ---------------------------------------------------------------- Limits

namespace {

std::optional<std::string_view> bearer_token(std::optional<std::string_view> auth) {
    if (!auth) return std::nullopt;
    std::string_view v = *auth;
    if (v.size() < 7 || !http::iequals(v.substr(0, 7), "bearer ")) return std::nullopt;
    v.remove_prefix(7);
    while (!v.empty() && v.front() == ' ') v.remove_prefix(1);
    if (v.empty()) return std::nullopt;
    return v;
}

TenantConfig parse_tenant(const nlohmann::json& j, const std::string& fallback_name) {
    TenantConfig c;
    c.name = j.value("name", fallback_name);
    c.key = j.value("key", std::string{});
    c.rps = j.value("rps", 0.0);
    c.burst = j.value("burst", 0.0);
    c.max_concurrent = j.value("max_concurrent", 0u);
    c.tokens_per_minute = j.value("tokens_per_minute", uint64_t{0});
    return c;
}

}  // namespace

Tenant* Limits::add(TenantConfig cfg, double now) {
    auto t = std::make_unique<Tenant>();
    double burst = cfg.burst > 0 ? cfg.burst : std::max(1.0, cfg.rps);
    t->requests = cfg.rps > 0 ? TokenBucket(burst, cfg.rps, now) : TokenBucket();
    t->tokens = cfg.tokens_per_minute > 0
                    ? TokenBucket(static_cast<double>(cfg.tokens_per_minute),
                                  static_cast<double>(cfg.tokens_per_minute) / 60.0, now)
                    : TokenBucket();
    t->cfg = std::move(cfg);
    Tenant* raw = t.get();
    if (!raw->cfg.key.empty()) by_key_[raw->cfg.key] = raw;
    tenants_.push_back(std::move(t));
    return raw;
}

void Limits::use_unlimited(double now) {
    tenants_.clear();
    by_key_.clear();
    TenantConfig c;
    c.name = "default";
    default_ = add(c, now);
    configured_ = false;
}

bool Limits::load_file(const std::string& path, std::string& err) {
    std::ifstream f(path);
    if (!f) {
        err = "cannot open tenants file " + path;
        return false;
    }
    std::stringstream ss;
    ss << f.rdbuf();
    return load_json(ss.str(), err, 0.0);
}

bool Limits::load_json(std::string_view json, std::string& err, double now) {
    auto j = nlohmann::json::parse(json.begin(), json.end(), nullptr, false);
    if (!j.is_object()) {
        err = "tenants config is not a JSON object";
        return false;
    }
    tenants_.clear();
    by_key_.clear();
    default_ = nullptr;
    try {
        require_api_key_ = j.value("require_api_key", false);
        default_max_tokens_ = j.value("default_max_tokens", uint64_t{1024});
        if (auto d = j.find("default"); d != j.end() && d->is_object()) {
            auto c = parse_tenant(*d, "default");
            c.key.clear();
            default_ = add(c, now);
        } else if (!require_api_key_) {
            TenantConfig c;
            c.name = "default";
            default_ = add(c, now);
        }
        if (auto ts = j.find("tenants"); ts != j.end()) {
            if (!ts->is_array()) {
                err = "\"tenants\" must be an array";
                return false;
            }
            for (const auto& tj : *ts) {
                auto c = parse_tenant(tj, "tenant" + std::to_string(tenants_.size()));
                if (c.key.empty()) {
                    err = "tenant \"" + c.name + "\" has no \"key\"";
                    return false;
                }
                if (by_key_.count(c.key)) {
                    err = "duplicate API key for tenant \"" + c.name + "\"";
                    return false;
                }
                add(c, now);
            }
        }
    } catch (const nlohmann::json::exception& e) {
        err = std::string("tenants config: ") + e.what();
        return false;
    }
    configured_ = true;
    return true;
}

Tenant* Limits::resolve(std::optional<std::string_view> authorization) {
    if (auto key = bearer_token(authorization)) {
        auto& m = by_key_;
        auto it = m.find(std::string(*key));
        if (it != m.end()) return it->second;
    }
    return require_api_key_ ? nullptr : default_;
}

Tenant* Limits::find_by_name(std::string_view name) {
    for (auto& t : tenants_)
        if (t->cfg.name == name) return t.get();
    return nullptr;
}

Admission Limits::admit_impl(std::optional<std::string_view> authorization, uint64_t want_tokens, double now) {
    Admission a;
    Tenant* t = resolve(authorization);
    if (!t) {
        a.reject = Reject::kUnauthorized;
        a.message = "missing or unknown API key";
        return a;
    }
    a.tenant = t;
    // Check every limit before consuming any, so a rejection never leaves partial state behind.
    if (t->cfg.max_concurrent > 0 && t->inflight >= t->cfg.max_concurrent) {
        ++t->rejected_concurrency;
        a.reject = Reject::kConcurrency;
        a.retry_after_s = 1;
        a.message = "too many concurrent requests for tenant " + t->cfg.name;
        return a;
    }
    double wait_req = t->requests.wait_for(1, now);
    if (wait_req > 0) {
        ++t->rejected_rate;
        a.reject = Reject::kRate;
        a.retry_after_s = wait_req;
        a.message = "request rate limit exceeded for tenant " + t->cfg.name;
        return a;
    }
    if (want_tokens > 0 && !t->tokens.unlimited()) {
        double want = static_cast<double>(want_tokens);
        if (want > t->tokens.capacity()) {
            ++t->rejected_tokens;
            a.reject = Reject::kTooLarge;
            a.message = "request needs " + std::to_string(want_tokens) + " tokens, more than the per-minute budget";
            return a;
        }
        double wait_tok = t->tokens.wait_for(want, now);
        if (wait_tok > 0) {
            ++t->rejected_tokens;
            a.reject = Reject::kTokens;
            a.retry_after_s = wait_tok;
            a.message = "token budget exhausted for tenant " + t->cfg.name;
            return a;
        }
        t->tokens.try_take(want, now);
        a.reserved = want_tokens;
        t->tokens_reserved += want_tokens;
    }
    t->requests.try_take(1, now);
    ++t->inflight;
    ++t->admitted;
    return a;
}

Admission Limits::admit(std::optional<std::string_view> authorization, uint64_t prompt_tokens, uint64_t max_tokens,
                        double now) {
    uint64_t completion = max_tokens > 0 ? max_tokens : default_max_tokens_;
    return admit_impl(authorization, prompt_tokens + completion, now);
}

Admission Limits::admit_plain(std::optional<std::string_view> authorization, double now) {
    return admit_impl(authorization, 0, now);
}

void Limits::settle(Tenant* t, uint64_t reserved, uint64_t charge, bool estimated, double now) {
    if (!t) return;
    if (t->inflight > 0) --t->inflight;
    if (estimated) ++t->settled_estimated;
    t->tokens_settled += charge;
    if (t->tokens.unlimited() || reserved == 0) return;
    if (charge < reserved) {
        t->tokens.give_back(static_cast<double>(reserved - charge), now);
    } else if (charge > reserved) {
        t->tokens.force_take(static_cast<double>(charge - reserved), now);
    }
}

std::string Limits::metrics_fields() const {
    std::ostringstream o;
    o << "\"tenants\":[";
    bool first = true;
    for (const auto& t : tenants_) {
        if (!first) o << ',';
        first = false;
        o << "{\"name\":\"" << t->cfg.name << "\",\"inflight\":" << t->inflight << ",\"admitted\":" << t->admitted
          << ",\"rejected_rate\":" << t->rejected_rate << ",\"rejected_concurrency\":" << t->rejected_concurrency
          << ",\"rejected_tokens\":" << t->rejected_tokens << ",\"tokens_reserved\":" << t->tokens_reserved
          << ",\"tokens_settled\":" << t->tokens_settled << ",\"settled_estimated\":" << t->settled_estimated << '}';
    }
    o << ']';
    return o.str();
}

}  // namespace pg
