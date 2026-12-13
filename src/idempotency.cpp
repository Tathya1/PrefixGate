#include "idempotency.hpp"

namespace pg {

uint64_t IdempotencyStore::fingerprint(std::string_view method, std::string_view path, std::string_view body) {
    uint64_t h = 1469598103934665603ULL;
    auto mix = [&h](std::string_view s) {
        for (unsigned char c : s) {
            h ^= c;
            h *= 1099511628211ULL;
        }
        h ^= 0xff;  // field separator, so ("ab","c") != ("a","bc")
        h *= 1099511628211ULL;
    };
    mix(method);
    mix(path);
    mix(body);
    return h;
}

std::string IdempotencyStore::full_key(std::string_view scope, std::string_view key) {
    std::string k;
    k.reserve(scope.size() + 1 + key.size());
    k.append(scope);
    k.push_back('\0');
    k.append(key);
    return k;
}

IdempotencyStore::Lookup IdempotencyStore::begin(std::string_view scope, std::string_view key, uint64_t fp,
                                                 double now) {
    expire(now);
    auto [it, inserted] = map_.try_emplace(full_key(scope, key));
    Entry& e = it->second;
    if (inserted) {
        e.fp = fp;
        return {Outcome::kNew, nullptr};
    }
    if (!e.done) {
        ++conflicts;
        return {Outcome::kInFlight, nullptr};
    }
    if (e.fp != fp) {
        ++mismatches;
        return {Outcome::kMismatch, nullptr};
    }
    ++replays;
    return {Outcome::kReplay, &e.resp};
}

bool IdempotencyStore::complete(std::string_view scope, std::string_view key, StoredResponse resp, double now) {
    auto it = map_.find(full_key(scope, key));
    if (it == map_.end() || it->second.done) return false;
    if (resp.body.size() > opt_.max_body) {
        ++too_large;
        map_.erase(it);  // cannot replay it, so do not hold the key
        return false;
    }
    Entry& e = it->second;
    e.done = true;
    e.expires_at = now + opt_.ttl_s;
    e.resp = std::move(resp);
    order_.emplace_back(e.expires_at, it->first);
    ++completed_live_;
    ++stored;
    expire(now);
    return true;
}

void IdempotencyStore::abort(std::string_view scope, std::string_view key) {
    auto it = map_.find(full_key(scope, key));
    if (it != map_.end() && !it->second.done) map_.erase(it);
}

void IdempotencyStore::restore(std::string_view scope, std::string_view key, uint64_t fp, StoredResponse resp,
                               double expires_at, double now) {
    if (expires_at <= now) return;
    auto k = full_key(scope, key);
    auto it = map_.find(k);
    if (it != map_.end()) {
        if (it->second.done) return;  // already restored
        map_.erase(it);
    }
    Entry e;
    e.fp = fp;
    e.done = true;
    e.expires_at = expires_at;
    e.resp = std::move(resp);
    map_.emplace(k, std::move(e));
    // Log replay happens in time order, so appending keeps `order_` sorted by expiry.
    order_.emplace_back(expires_at, std::move(k));
    ++completed_live_;
    expire(now);
}

void IdempotencyStore::expire(double now) {
    while (!order_.empty() && (order_.front().first <= now || order_.size() > opt_.max_keys)) {
        auto it = map_.find(order_.front().second);
        if (it != map_.end() && it->second.done) {
            map_.erase(it);
            --completed_live_;
        }
        order_.pop_front();
    }
}

void IdempotencyStore::for_each_completed(
    const std::function<void(std::string_view, std::string_view, uint64_t, double, const StoredResponse&)>& fn) const {
    for (const auto& [expires_at, k] : order_) {
        auto it = map_.find(k);
        // `order_` may still name a key that was evicted and later reused; only the live entry counts.
        if (it == map_.end() || !it->second.done || it->second.expires_at != expires_at) continue;
        auto sep = k.find('\0');
        std::string_view full(k);
        fn(full.substr(0, sep), full.substr(sep + 1), it->second.fp, expires_at, it->second.resp);
    }
}

}  // namespace pg
