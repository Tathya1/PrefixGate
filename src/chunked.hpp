// Incremental decoder for HTTP/1.1 chunked transfer coding (RFC 9112 §7.1).
// Accepts input split at arbitrary byte boundaries and hands decoded payload to a callback.
// Chunk extensions and trailers are skipped. On malformed framing it stops (ok() == false).
#pragma once

#include <algorithm>
#include <cstdint>
#include <string>
#include <string_view>

namespace pg {

class ChunkedDecoder {
public:
    template <typename OnData>
    void feed(std::string_view raw, OnData&& on_data);

    bool ok() const { return ok_; }
    bool done() const { return state_ == State::kDone; }

private:
    enum class State : uint8_t { kSize, kData, kDataCrlf, kTrailer, kDone };
    bool parse_size_line();

    State state_ = State::kSize;
    bool ok_ = true;
    std::string size_line_;
    uint64_t left_ = 0;
    std::string trailer_line_;
};

template <typename OnData>
void ChunkedDecoder::feed(std::string_view raw, OnData&& on_data) {
    std::size_t i = 0;
    while (i < raw.size() && ok_) {
        switch (state_) {
            case State::kSize: {
                char c = raw[i++];
                if (c == '\n') {
                    if (!parse_size_line()) return;
                } else if (size_line_.size() < 256) {
                    size_line_ += c;
                } else {
                    ok_ = false;
                }
                break;
            }
            case State::kData: {
                std::size_t take = static_cast<std::size_t>(std::min<uint64_t>(left_, raw.size() - i));
                on_data(raw.substr(i, take));
                i += take;
                left_ -= take;
                if (left_ == 0) state_ = State::kDataCrlf;
                break;
            }
            case State::kDataCrlf:
                if (raw[i++] == '\n') state_ = State::kSize;
                break;
            case State::kTrailer: {
                char c = raw[i++];
                if (c == '\n') {
                    bool empty = trailer_line_.empty() || trailer_line_ == "\r";
                    trailer_line_.clear();
                    if (empty) state_ = State::kDone;
                } else if (trailer_line_.size() < 1024) {
                    trailer_line_ += c;
                }
                break;
            }
            case State::kDone:
                return;
        }
    }
}

}  // namespace pg
