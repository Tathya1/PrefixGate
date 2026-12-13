#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "check.hpp"
#include "ledger.hpp"
#include "wal.hpp"

using namespace pg;

namespace {
std::string temp_path(const char* name) {
    char tmpl[] = "/tmp/pgwal-XXXXXX";
    const char* dir = ::mkdtemp(tmpl);
    return std::string(dir ? dir : "/tmp") + "/" + name;
}
std::string read_file(const std::string& p) {
    std::ifstream f(p, std::ios::binary);
    std::stringstream ss;
    ss << f.rdbuf();
    return ss.str();
}
void write_file(const std::string& p, const std::string& d) {
    std::ofstream f(p, std::ios::binary | std::ios::trunc);
    f << d;
}
struct Opened {
    std::vector<std::pair<uint8_t, std::string>> records;
    WalReplayResult result;
    bool ok = false;
    std::string err;
};
Opened open_wal(Wal& w, const std::string& path) {
    Opened o;
    o.ok = w.open(path, true, [&](uint8_t t, std::string_view p) { o.records.emplace_back(t, std::string(p)); },
                  o.result, o.err);
    return o;
}
}  // namespace

TEST(crc32c_known_vector) {
    CHECK_EQ(crc32c("123456789"), 0xE3069283u);  // standard CRC-32C check value
    CHECK_EQ(crc32c(""), 0u);
}

TEST(codec_round_trips) {
    Encoder e;
    e.u8(7);
    e.u16(65535);
    e.u32(0xdeadbeef);
    e.u64(0x0123456789abcdefULL);
    e.i64(-42);
    e.f64(3.25);
    e.str("héllo");
    Decoder d(e.data());
    uint8_t a;
    uint16_t b;
    uint32_t c;
    uint64_t f;
    int64_t g;
    double h;
    std::string s;
    CHECK(d.u8(a) && d.u16(b) && d.u32(c) && d.u64(f) && d.i64(g) && d.f64(h) && d.str(s));
    CHECK(a == 7 && b == 65535 && c == 0xdeadbeef && f == 0x0123456789abcdefULL && g == -42 && h == 3.25);
    CHECK(s == "héllo" && d.done());
    uint8_t extra;
    CHECK(!d.u8(extra));  // reading past the end fails instead of overrunning
}

TEST(wal_appends_survive_reopen) {
    auto path = temp_path("a.wal");
    {
        Wal w;
        auto o = open_wal(w, path);
        CHECK(o.ok && o.records.empty());
        w.append(1, "first");
        w.append(2, std::string(100000, 'x'));
        std::string err;
        CHECK(w.sync(err));
        w.append(1, "third");
        CHECK(w.sync(err));
        CHECK_EQ(w.syncs(), 2u);
    }
    Wal w;
    auto o = open_wal(w, path);
    CHECK(o.ok);
    CHECK_EQ(o.records.size(), 3u);
    CHECK(o.records[0] == std::make_pair(uint8_t{1}, std::string("first")));
    CHECK_EQ(o.records[1].second.size(), 100000u);
    CHECK_EQ(o.result.truncated_bytes, 0u);
    CHECK(o.result.stop_reason.empty());
}

TEST(wal_torn_tail_is_truncated) {
    auto path = temp_path("c.wal");
    {
        Wal w;
        open_wal(w, path);
        w.append(1, "good one");
        w.append(1, "good two");
        std::string err;
        w.sync(err);
    }
    std::string data = read_file(path);
    std::string full = data;
    // a crash in the middle of writing a third record leaves part of its frame
    std::string third = Wal::frame(1, "half-written record");
    write_file(path, data + third.substr(0, third.size() / 2));
    {
        Wal w;
        auto o = open_wal(w, path);
        CHECK(o.ok);
        CHECK_EQ(o.records.size(), 2u);
        CHECK_EQ(o.result.truncated_bytes, third.size() / 2);
        CHECK(!o.result.stop_reason.empty());
        w.append(1, "after recovery");
        std::string err;
        CHECK(w.sync(err));
    }
    Wal w;
    auto o = open_wal(w, path);
    CHECK_EQ(o.records.size(), 3u);  // the new record follows the good data, not the torn bytes
    CHECK(o.records[2].second == "after recovery");
    CHECK_EQ(o.result.truncated_bytes, 0u);
}

TEST(wal_bit_flip_stops_replay_at_last_good_record) {
    auto path = temp_path("d.wal");
    {
        Wal w;
        open_wal(w, path);
        for (int i = 0; i < 5; ++i) w.append(1, "record " + std::to_string(i));
        std::string err;
        w.sync(err);
    }
    std::string data = read_file(path);
    // flip one bit inside the payload of the third record
    std::size_t rec = Wal::frame(1, "record 0").size();
    std::size_t pos = Wal::kMagic.size() + 2 * rec + 10;
    data[pos] = static_cast<char>(data[pos] ^ 0x04);
    write_file(path, data);
    Wal w;
    auto o = open_wal(w, path);
    CHECK(o.ok);
    CHECK_EQ(o.records.size(), 2u);
    CHECK(o.result.stop_reason == "checksum mismatch");
    CHECK_EQ(o.result.truncated_bytes, 3 * rec);
}

TEST(wal_refuses_foreign_files) {
    auto path = temp_path("e.wal");
    write_file(path, "this is somebody's important file");
    Wal w;
    auto o = open_wal(w, path);
    CHECK(!o.ok);
    CHECK(read_file(path) == "this is somebody's important file");  // untouched
}

TEST(wal_rewrite_replaces_contents_atomically) {
    auto path = temp_path("f.wal");
    Wal w;
    open_wal(w, path);
    for (int i = 0; i < 100; ++i) w.append(1, std::string(1000, 'a'));
    std::string err;
    w.sync(err);
    uint64_t before = w.size_bytes();
    std::string image = Wal::frame(1, "snapshot") + Wal::frame(2, "kept");
    CHECK(w.rewrite(image, err));
    CHECK(w.size_bytes() < before);
    w.append(1, "after compaction");
    CHECK(w.sync(err));
    Wal w2;
    auto o = open_wal(w2, path);
    CHECK_EQ(o.records.size(), 3u);
    CHECK(o.records[0].second == "snapshot" && o.records[2].second == "after compaction");
    CHECK(::access((path + ".compact").c_str(), F_OK) != 0);  // temp file gone
}

TEST(ledger_balances_and_rejects_unbalanced) {
    Ledger l;
    Txn t{1, 0, "r1", false, {{"tenant:a", -100}, {"upstream:u1", 100}}};
    CHECK(l.apply(t));
    Txn bad{2, 0, "r2", false, {{"tenant:a", -5}, {"upstream:u1", 4}}};
    CHECK(!l.apply(bad));
    CHECK(!l.apply(Txn{3, 0, "r3", false, {}}));
    CHECK_EQ(l.balance("tenant:a"), -100);
    CHECK_EQ(l.balance("upstream:u1"), 100);
    CHECK_EQ(l.total(), 0);
    CHECK_EQ(l.rejected(), 2u);
    CHECK_EQ(l.next_id(), 2u);
}

TEST(ledger_snapshot_reproduces_balances) {
    Ledger l;
    l.apply({7, 0, "a", false, {{"tenant:a", -30}, {"upstream:x", 30}}});
    l.apply({8, 0, "b", true, {{"tenant:b", -12}, {"upstream:x", 12}}});
    l.apply({9, 0, "c", false, {{"tenant:a", -1}, {"upstream:y", 1}}});
    Ledger restored;
    CHECK(restored.apply(l.snapshot(0)));
    for (const auto& [acct, bal] : l.balances()) CHECK_EQ(restored.balance(acct), bal);
    CHECK_EQ(restored.next_id(), l.next_id());
}

TEST(record_codecs_round_trip_and_reject_garbage) {
    Txn t{5, 1700000000.5, "pg-1-0", true, {{"tenant:a", -9}, {"upstream:b", 9}}};
    auto d = decode_txn(encode_txn(t));
    CHECK(d && d->id == 5 && d->estimated && d->postings.size() == 2 && d->postings[1].amount == 9);
    CHECK(!decode_txn("short"));
    std::string trailing = encode_txn(t) + "x";
    CHECK(!decode_txn(trailing));
    IdempotencyRecord r{"acme", "key", 42, 99.5, 201, "text/event-stream", "data: x\n\n"};
    auto r2 = decode_idempotency(encode_idempotency(r));
    CHECK(r2 && r2->key == "key" && r2->status == 201 && r2->body == r.body && r2->expires_at == 99.5);
    CHECK(!decode_idempotency("garbage"));
}

TEST(commit_record_keeps_charge_and_result_together) {
    CommitRecord both;
    both.txn = Txn{3, 1.0, "pg-2-0", false, {{"tenant:a", -7}, {"upstream:u", 7}}};
    both.idempotency = IdempotencyRecord{"a", "k", 1, 2.0, 200, "application/json", "{}"};
    auto d = decode_commit(encode_commit(both));
    CHECK(d && d->txn && d->idempotency && d->txn->postings[0].amount == -7 && d->idempotency->key == "k");

    CommitRecord charge_only;
    charge_only.txn = both.txn;
    auto c = decode_commit(encode_commit(charge_only));
    CHECK(c && c->txn && !c->idempotency);
    CHECK(CommitRecord{}.empty());

    std::string enc = encode_commit(both);
    CHECK(!decode_commit(enc.substr(0, enc.size() - 1)));  // truncated
    CHECK(!decode_commit(enc + "x"));                       // trailing bytes
    enc[0] = 4;                                              // unknown flag
    CHECK(!decode_commit(enc));
}
