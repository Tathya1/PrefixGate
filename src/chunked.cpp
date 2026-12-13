#include "chunked.hpp"

#include <charconv>

namespace pg {

bool ChunkedDecoder::parse_size_line() {
    std::string_view sv(size_line_);
    if (!sv.empty() && sv.back() == '\r') sv.remove_suffix(1);
    sv = sv.substr(0, sv.find(';'));  // drop chunk extensions
    while (!sv.empty() && (sv.back() == ' ' || sv.back() == '\t')) sv.remove_suffix(1);
    uint64_t n = 0;
    auto [p, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), n, 16);
    size_line_.clear();
    if (sv.empty() || ec != std::errc{} || p != sv.data() + sv.size()) {
        ok_ = false;
        return false;
    }
    if (n == 0) {
        state_ = State::kTrailer;
    } else {
        left_ = n;
        state_ = State::kData;
    }
    return true;
}

}  // namespace pg
