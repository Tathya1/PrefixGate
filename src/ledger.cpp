#include "ledger.hpp"

#include "wal.hpp"

namespace pg {

bool Ledger::apply(const Txn& t) {
    int64_t sum = 0;
    for (const auto& p : t.postings) sum += p.amount;
    if (t.postings.empty() || sum != 0) {
        ++rejected_;
        return false;
    }
    for (const auto& p : t.postings) {
        auto it = balances_.find(p.account);
        if (it == balances_.end()) it = balances_.emplace(p.account, 0).first;
        it->second += p.amount;
        total_ += p.amount;
    }
    ++txns_;
    if (t.id >= next_id_) next_id_ = t.id + 1;
    return true;
}

int64_t Ledger::balance(std::string_view account) const {
    auto it = balances_.find(account);
    return it == balances_.end() ? 0 : it->second;
}

Txn Ledger::snapshot(double wall_time) const {
    Txn t;
    t.id = next_id_ > 0 ? next_id_ - 1 : 0;  // keeps the id sequence monotonic after recovery
    t.wall_time = wall_time;
    t.reference = "snapshot";
    for (const auto& [account, bal] : balances_)
        if (bal != 0) t.postings.push_back({account, bal});
    return t;
}

std::string encode_txn(const Txn& t) {
    Encoder e;
    e.u64(t.id);
    e.f64(t.wall_time);
    e.str(t.reference);
    e.u8(t.estimated ? 1 : 0);
    e.u32(static_cast<uint32_t>(t.postings.size()));
    for (const auto& p : t.postings) {
        e.str(p.account);
        e.i64(p.amount);
    }
    return std::move(e.data());
}

std::optional<Txn> decode_txn(std::string_view payload) {
    Decoder d(payload);
    Txn t;
    uint8_t est = 0;
    uint32_t n = 0;
    if (!d.u64(t.id) || !d.f64(t.wall_time) || !d.str(t.reference) || !d.u8(est) || !d.u32(n)) return std::nullopt;
    if (n > 1'000'000) return std::nullopt;
    t.estimated = est != 0;
    t.postings.resize(n);
    for (auto& p : t.postings)
        if (!d.str(p.account) || !d.i64(p.amount)) return std::nullopt;
    if (!d.done()) return std::nullopt;
    return t;
}

std::string encode_idempotency(const IdempotencyRecord& r) {
    Encoder e;
    e.str(r.scope);
    e.str(r.key);
    e.u64(r.fingerprint);
    e.f64(r.expires_at);
    e.u16(static_cast<uint16_t>(r.status));
    e.str(r.content_type);
    e.str(r.body);
    return std::move(e.data());
}

std::optional<IdempotencyRecord> decode_idempotency(std::string_view payload) {
    Decoder d(payload);
    IdempotencyRecord r;
    uint16_t status = 0;
    if (!d.str(r.scope) || !d.str(r.key) || !d.u64(r.fingerprint) || !d.f64(r.expires_at) || !d.u16(status) ||
        !d.str(r.content_type) || !d.str(r.body) || !d.done())
        return std::nullopt;
    r.status = status;
    return r;
}

std::string encode_commit(const CommitRecord& c) {
    Encoder e;
    e.u8(static_cast<uint8_t>((c.txn ? 1 : 0) | (c.idempotency ? 2 : 0)));
    if (c.txn) e.str(encode_txn(*c.txn));
    if (c.idempotency) e.str(encode_idempotency(*c.idempotency));
    return std::move(e.data());
}

std::optional<CommitRecord> decode_commit(std::string_view payload) {
    Decoder d(payload);
    uint8_t flags = 0;
    if (!d.u8(flags) || (flags & ~3u) != 0) return std::nullopt;
    CommitRecord c;
    std::string part;
    if (flags & 1) {
        if (!d.str(part) || !(c.txn = decode_txn(part))) return std::nullopt;
    }
    if (flags & 2) {
        if (!d.str(part) || !(c.idempotency = decode_idempotency(part))) return std::nullopt;
    }
    if (!d.done()) return std::nullopt;
    return c;
}

}  // namespace pg
