// Write-ahead log: an append-only file of checksummed records.
//
// File   = magic "PGWAL01\n" then records
// Record = [u32 len][u32 crc32c][u8 type][payload: len-1 bytes]   (little-endian; crc covers type+payload)
//
// Appends go to an in-memory buffer; sync() writes the buffer and calls fdatasync once. The gateway calls
// sync() once per event-loop batch (group commit), so many requests share one disk flush.
//
// Recovery reads records in order and stops at the first one that is incomplete (a torn write from a
// crash), too long, or fails its checksum; the file is truncated there so new records follow good data.
#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <string_view>

namespace pg {

uint32_t crc32c(std::string_view data, uint32_t crc = 0);

// Little-endian encoding helpers for record payloads.
class Encoder {
public:
    void u8(uint8_t v) { buf_.push_back(static_cast<char>(v)); }
    void u16(uint16_t v);
    void u32(uint32_t v);
    void u64(uint64_t v);
    void i64(int64_t v) { u64(static_cast<uint64_t>(v)); }
    void f64(double v);
    void str(std::string_view s);  // u32 length + bytes
    std::string& data() { return buf_; }

private:
    std::string buf_;
};

class Decoder {
public:
    explicit Decoder(std::string_view d) : d_(d) {}
    bool u8(uint8_t& v);
    bool u16(uint16_t& v);
    bool u32(uint32_t& v);
    bool u64(uint64_t& v);
    bool i64(int64_t& v);
    bool f64(double& v);
    bool str(std::string& s);
    bool done() const { return pos_ == d_.size(); }

private:
    bool take(std::size_t n, const char*& p);
    std::string_view d_;
    std::size_t pos_ = 0;
};

struct WalReplayResult {
    uint64_t records = 0;
    uint64_t valid_bytes = 0;      // offset of the end of the last good record
    uint64_t truncated_bytes = 0;  // bytes dropped after it
    std::string stop_reason;       // why replay stopped early ("" = clean end)
};

class Wal {
public:
    static constexpr std::string_view kMagic = "PGWAL01\n";
    static constexpr uint32_t kMaxRecord = 64u << 20;

    Wal() = default;
    ~Wal();
    Wal(const Wal&) = delete;
    Wal& operator=(const Wal&) = delete;

    // Opens (creating if needed) and replays the log, calling `on_record(type, payload)` for each good
    // record, then truncates any bad tail. `sync` false skips fdatasync (benchmarks only).
    bool open(const std::string& path, bool sync, const std::function<void(uint8_t, std::string_view)>& on_record,
              WalReplayResult& result, std::string& err);

    void append(uint8_t type, std::string_view payload);
    bool has_pending() const { return !pending_.empty(); }
    // Writes pending records and makes them durable. Returns false on I/O error.
    bool sync(std::string& err);

    // Encodes one record ([len][crc][type][payload]); concatenations of frames form a log body.
    static std::string frame(uint8_t type, std::string_view payload);

    // Replaces the log with `records` (a compacted log body made of frame() outputs): written to a temp
    // file, fsynced, renamed over the log, directory fsynced. Pending appends are flushed first.
    bool rewrite(std::string_view records, std::string& err);

    uint64_t size_bytes() const { return size_; }
    uint64_t syncs() const { return syncs_; }
    uint64_t appends() const { return appends_; }
    bool enabled() const { return fd_ >= 0; }
    const std::string& path() const { return path_; }

private:
    bool write_all(int fd, std::string_view data, std::string& err);
    int fd_ = -1;
    bool sync_ = true;
    std::string path_;
    std::string pending_;
    uint64_t size_ = 0;
    uint64_t syncs_ = 0;
    uint64_t appends_ = 0;
};

}  // namespace pg
