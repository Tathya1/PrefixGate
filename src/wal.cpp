#include "wal.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstring>
#include <vector>

namespace pg {

// ---------------------------------------------------------------- CRC32C (Castagnoli), table driven

namespace {
std::array<uint32_t, 256> make_table() {
    std::array<uint32_t, 256> t{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t c = i;
        for (int k = 0; k < 8; ++k) c = (c & 1) ? (c >> 1) ^ 0x82F63B78u : c >> 1;
        t[i] = c;
    }
    return t;
}
}  // namespace

uint32_t crc32c(std::string_view data, uint32_t crc) {
    static const auto table = make_table();
    crc = ~crc;
    for (unsigned char b : data) crc = table[(crc ^ b) & 0xff] ^ (crc >> 8);
    return ~crc;
}

// ---------------------------------------------------------------- encoding

void Encoder::u16(uint16_t v) {
    for (int i = 0; i < 2; ++i) buf_.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
}
void Encoder::u32(uint32_t v) {
    for (int i = 0; i < 4; ++i) buf_.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
}
void Encoder::u64(uint64_t v) {
    for (int i = 0; i < 8; ++i) buf_.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
}
void Encoder::f64(double v) {
    uint64_t bits;
    std::memcpy(&bits, &v, sizeof(bits));
    u64(bits);
}
void Encoder::str(std::string_view s) {
    u32(static_cast<uint32_t>(s.size()));
    buf_.append(s);
}

bool Decoder::take(std::size_t n, const char*& p) {
    if (d_.size() - pos_ < n) return false;
    p = d_.data() + pos_;
    pos_ += n;
    return true;
}
bool Decoder::u8(uint8_t& v) {
    const char* p;
    if (!take(1, p)) return false;
    v = static_cast<uint8_t>(p[0]);
    return true;
}
bool Decoder::u16(uint16_t& v) {
    const char* p;
    if (!take(2, p)) return false;
    v = static_cast<uint16_t>(static_cast<unsigned char>(p[0]) | (static_cast<unsigned char>(p[1]) << 8));
    return true;
}
bool Decoder::u32(uint32_t& v) {
    const char* p;
    if (!take(4, p)) return false;
    v = 0;
    for (int i = 3; i >= 0; --i) v = (v << 8) | static_cast<unsigned char>(p[i]);
    return true;
}
bool Decoder::u64(uint64_t& v) {
    const char* p;
    if (!take(8, p)) return false;
    v = 0;
    for (int i = 7; i >= 0; --i) v = (v << 8) | static_cast<unsigned char>(p[i]);
    return true;
}
bool Decoder::i64(int64_t& v) {
    uint64_t u;
    if (!u64(u)) return false;
    v = static_cast<int64_t>(u);
    return true;
}
bool Decoder::f64(double& v) {
    uint64_t bits;
    if (!u64(bits)) return false;
    std::memcpy(&v, &bits, sizeof(v));
    return true;
}
bool Decoder::str(std::string& s) {
    uint32_t n;
    const char* p;
    if (!u32(n) || !take(n, p)) return false;
    s.assign(p, n);
    return true;
}

// ---------------------------------------------------------------- Wal

std::string Wal::frame(uint8_t type, std::string_view payload) {
    std::string body;
    body.reserve(1 + payload.size());
    body.push_back(static_cast<char>(type));
    body.append(payload);
    Encoder e;
    e.u32(static_cast<uint32_t>(body.size()));
    e.u32(crc32c(body));
    e.data().append(body);
    return std::move(e.data());
}

namespace {
bool fsync_dir(const std::string& path) {
    auto slash = path.rfind('/');
    std::string dir = slash == std::string::npos ? "." : (slash == 0 ? "/" : path.substr(0, slash));
    int d = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (d < 0) return false;
    bool ok = ::fsync(d) == 0;
    ::close(d);
    return ok;
}
}  // namespace

Wal::~Wal() {
    if (fd_ >= 0) {
        std::string err;
        sync(err);
        ::close(fd_);
    }
}

bool Wal::write_all(int fd, std::string_view data, std::string& err) {
    while (!data.empty()) {
        ssize_t n = ::write(fd, data.data(), data.size());
        if (n < 0) {
            if (errno == EINTR) continue;
            err = std::string("wal write: ") + std::strerror(errno);
            return false;
        }
        data.remove_prefix(static_cast<std::size_t>(n));
    }
    return true;
}

bool Wal::open(const std::string& path, bool sync, const std::function<void(uint8_t, std::string_view)>& on_record,
               WalReplayResult& result, std::string& err) {
    path_ = path;
    sync_ = sync;
    fd_ = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    if (fd_ < 0) {
        err = "open " + path + ": " + std::strerror(errno);
        return false;
    }
    // Read the whole log. (A compacted log stays small; see rewrite().)
    std::string data;
    {
        char buf[1 << 16];
        for (;;) {
            ssize_t n = ::read(fd_, buf, sizeof(buf));
            if (n < 0) {
                if (errno == EINTR) continue;
                err = "read " + path + ": " + std::strerror(errno);
                return false;
            }
            if (n == 0) break;
            data.append(buf, static_cast<std::size_t>(n));
        }
    }
    if (data.empty()) {
        if (!write_all(fd_, kMagic, err)) return false;
        if (sync_ && (::fdatasync(fd_) != 0 || !fsync_dir(path))) {
            err = "sync new wal: " + std::string(std::strerror(errno));
            return false;
        }
        size_ = kMagic.size();
        result.valid_bytes = size_;
        return true;
    }
    if (data.size() < kMagic.size() || std::string_view(data).substr(0, kMagic.size()) != kMagic) {
        err = path + " is not a PrefixGate WAL (bad magic); refusing to touch it";
        return false;
    }
    std::size_t pos = kMagic.size();
    while (pos < data.size()) {
        if (data.size() - pos < 8) {
            result.stop_reason = "torn record header at end of log";
            break;
        }
        Decoder hdr(std::string_view(data).substr(pos, 8));
        uint32_t len = 0, crc = 0;
        hdr.u32(len);
        hdr.u32(crc);
        if (len == 0 || len > kMaxRecord) {
            result.stop_reason = "invalid record length " + std::to_string(len);
            break;
        }
        if (data.size() - pos - 8 < len) {
            result.stop_reason = "torn record body at end of log";
            break;
        }
        std::string_view body = std::string_view(data).substr(pos + 8, len);
        if (crc32c(body) != crc) {
            result.stop_reason = "checksum mismatch";
            break;
        }
        on_record(static_cast<uint8_t>(body[0]), body.substr(1));
        ++result.records;
        pos += 8 + len;
    }
    result.valid_bytes = pos;
    result.truncated_bytes = data.size() - pos;
    if (result.truncated_bytes > 0) {
        if (::ftruncate(fd_, static_cast<off_t>(pos)) != 0) {
            err = "truncate " + path + ": " + std::strerror(errno);
            return false;
        }
        if (sync_ && ::fdatasync(fd_) != 0) {
            err = "sync after truncate: " + std::string(std::strerror(errno));
            return false;
        }
    }
    if (::lseek(fd_, static_cast<off_t>(pos), SEEK_SET) < 0) {
        err = "seek: " + std::string(std::strerror(errno));
        return false;
    }
    size_ = pos;
    return true;
}

void Wal::append(uint8_t type, std::string_view payload) {
    if (fd_ < 0) return;
    pending_ += frame(type, payload);
    ++appends_;
}

bool Wal::sync(std::string& err) {
    if (fd_ < 0 || pending_.empty()) return true;
    if (!write_all(fd_, pending_, err)) return false;
    size_ += pending_.size();
    pending_.clear();
    if (sync_ && ::fdatasync(fd_) != 0) {
        err = std::string("wal fdatasync: ") + std::strerror(errno);
        return false;
    }
    ++syncs_;
    return true;
}

bool Wal::rewrite(std::string_view records, std::string& err) {
    if (fd_ < 0) return false;
    if (!sync(err)) return false;
    std::string image(kMagic);
    image.append(records);

    std::string tmp = path_ + ".compact";
    int t = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (t < 0) {
        err = "open " + tmp + ": " + std::strerror(errno);
        return false;
    }
    bool ok = write_all(t, image, err) && (!sync_ || ::fsync(t) == 0);
    ::close(t);
    if (!ok) {
        if (err.empty()) err = "fsync " + tmp + ": " + std::strerror(errno);
        ::unlink(tmp.c_str());
        return false;
    }
    if (::rename(tmp.c_str(), path_.c_str()) != 0) {
        err = "rename " + tmp + ": " + std::strerror(errno);
        ::unlink(tmp.c_str());
        return false;
    }
    if (sync_) fsync_dir(path_);
    // Switch to the new file.
    int nfd = ::open(path_.c_str(), O_RDWR | O_CLOEXEC);
    if (nfd < 0) {
        err = "reopen " + path_ + ": " + std::strerror(errno);
        return false;
    }
    ::lseek(nfd, 0, SEEK_END);
    ::close(fd_);
    fd_ = nfd;
    size_ = image.size();
    return true;
}

}  // namespace pg
