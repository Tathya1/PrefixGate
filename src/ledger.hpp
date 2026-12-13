// Double-entry ledger of LLM token usage.
//
// Every movement is a transaction whose postings sum to zero: settling a request debits the tenant's
// account and credits the upstream that did the work, e.g.
//     txn 42 (req pg-7-3):  tenant:acme  -1520     upstream:10.0.0.5:8000  +1520
// so "tokens consumed by acme" and "tokens served by each replica" are two views of the same entries, and
// the sum over all accounts is always zero. A non-zero total means corruption and is exported as
// `ledger_imbalance`. Balances are derived by replaying transactions; they are never stored on their own,
// except in a compaction snapshot, which is itself a balanced transaction.
#pragma once

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace pg {

struct Posting {
    std::string account;
    int64_t amount = 0;
};

struct Txn {
    uint64_t id = 0;
    double wall_time = 0;    // seconds since the Unix epoch
    std::string reference;   // request id
    bool estimated = false;  // charge not reported by the upstream (e.g. cancelled stream)
    std::vector<Posting> postings;
};

class Ledger {
public:
    // Rejects empty or unbalanced transactions (returns false, counted in rejected()).
    bool apply(const Txn& t);

    int64_t balance(std::string_view account) const;
    int64_t total() const { return total_; }  // must be 0
    uint64_t txns() const { return txns_; }
    uint64_t rejected() const { return rejected_; }
    uint64_t next_id() const { return next_id_; }
    uint64_t take_id() { return next_id_++; }
    const std::map<std::string, int64_t, std::less<>>& balances() const { return balances_; }

    // One balanced transaction that reproduces every non-zero balance (used to compact the log).
    Txn snapshot(double wall_time) const;

private:
    std::map<std::string, int64_t, std::less<>> balances_;
    int64_t total_ = 0;
    uint64_t txns_ = 0;
    uint64_t rejected_ = 0;
    uint64_t next_id_ = 1;
};

// ---- write-ahead log record types and codecs ----

// kLedgerTxn and kIdempotencyResult hold one item each (compaction writes these). The gateway logs each
// finished request as one kCommit record holding its charge and its idempotent result together, so a
// torn write can never keep one without the other (a stored result without its charge would let a retry
// replay it unbilled; a charge without its result would bill the retry a second time).
enum class RecordType : uint8_t { kLedgerTxn = 1, kIdempotencyResult = 2, kCommit = 3 };

std::string encode_txn(const Txn& t);
std::optional<Txn> decode_txn(std::string_view payload);

struct IdempotencyRecord {
    std::string scope, key;
    uint64_t fingerprint = 0;
    double expires_at = 0;  // wall-clock seconds
    int status = 0;
    std::string content_type, body;
};
std::string encode_idempotency(const IdempotencyRecord& r);
std::optional<IdempotencyRecord> decode_idempotency(std::string_view payload);

struct CommitRecord {
    std::optional<Txn> txn;
    std::optional<IdempotencyRecord> idempotency;
    bool empty() const { return !txn && !idempotency; }
};
std::string encode_commit(const CommitRecord& c);
std::optional<CommitRecord> decode_commit(std::string_view payload);

}  // namespace pg
