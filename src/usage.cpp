#include "usage.hpp"

#include <algorithm>
#include <charconv>
#include <nlohmann/json.hpp>

namespace pg {
namespace {

uint64_t u64(const nlohmann::json& obj, const char* key) {
    auto it = obj.find(key);
    if (it == obj.end()) return 0;
    if (it->is_number_unsigned()) return it->get<uint64_t>();
    if (it->is_number_integer()) return it->get<int64_t>() > 0 ? static_cast<uint64_t>(it->get<int64_t>()) : 0;
    return 0;
}

}  // namespace

void UsageSniffer::begin(bool chunked, bool event_stream) {
    *this = UsageSniffer{};
    active_ = true;
    chunked_ = chunked;
    sse_ = event_stream;
}

void UsageSniffer::feed(std::string_view raw) {
    if (!active_) return;
    if (!chunked_) {
        on_body(raw);
        return;
    }
    std::size_t i = 0;
    while (i < raw.size() && active_) {
        switch (cstate_) {
            case CState::kSize: {
                char c = raw[i++];
                if (c == '\n') {
                    std::string_view sv(size_line_);
                    if (!sv.empty() && sv.back() == '\r') sv.remove_suffix(1);
                    sv = sv.substr(0, sv.find(';'));  // drop chunk extensions
                    uint64_t n = 0;
                    auto [p, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), n, 16);
                    size_line_.clear();
                    if (ec != std::errc{} || p != sv.data() + sv.size()) {
                        active_ = false;  // not valid chunked framing: stop metering, never block the relay
                        break;
                    }
                    if (n == 0) {
                        cstate_ = CState::kTrailer;
                    } else {
                        chunk_left_ = n;
                        cstate_ = CState::kData;
                    }
                } else if (size_line_.size() < 256) {
                    size_line_ += c;
                } else {
                    active_ = false;
                }
                break;
            }
            case CState::kData: {
                std::size_t take = static_cast<std::size_t>(std::min<uint64_t>(chunk_left_, raw.size() - i));
                on_body(raw.substr(i, take));
                i += take;
                chunk_left_ -= take;
                if (chunk_left_ == 0) cstate_ = CState::kDataCrlf;
                break;
            }
            case CState::kDataCrlf:
                if (raw[i++] == '\n') cstate_ = CState::kSize;
                break;
            case CState::kTrailer: {
                char c = raw[i++];
                if (c == '\n') {
                    bool empty = trailer_line_.empty() || trailer_line_ == "\r";
                    trailer_line_.clear();
                    if (empty) cstate_ = CState::kDone;
                } else if (trailer_line_.size() < 1024) {
                    trailer_line_ += c;
                }
                break;
            }
            case CState::kDone:
                i = raw.size();
                break;
        }
    }
}

void UsageSniffer::on_body(std::string_view data) {
    if (!sse_) {
        if (json_overflow_) return;
        if (json_.size() + data.size() > kMaxJsonBody) {
            json_overflow_ = true;
            json_.clear();
            return;
        }
        json_.append(data);
        return;
    }
    std::size_t start = 0;
    while (start < data.size()) {
        auto nl = data.find('\n', start);
        if (nl == std::string_view::npos) {
            if (line_.size() + (data.size() - start) <= kMaxLine) line_.append(data.substr(start));
            return;
        }
        if (line_.size() + (nl - start) <= kMaxLine) line_.append(data.substr(start, nl - start));
        on_line(line_);
        line_.clear();
        start = nl + 1;
    }
}

void UsageSniffer::on_line(std::string_view line) {
    if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
    if (line.substr(0, 5) != "data:") return;
    line.remove_prefix(5);
    while (!line.empty() && line.front() == ' ') line.remove_prefix(1);
    if (line == "[DONE]") return;
    // Cheap checks first: only events that mention usage/timings are parsed as JSON.
    if (line.find("\"delta\"") != std::string_view::npos) ++content_events_;
    if (line.find("\"usage\"") != std::string_view::npos || line.find("\"timings\"") != std::string_view::npos)
        parse_usage_json(line);
}

void UsageSniffer::parse_usage_json(std::string_view json) {
    auto j = nlohmann::json::parse(json.begin(), json.end(), nullptr, false);
    if (!j.is_object()) return;
    if (auto it = j.find("usage"); it != j.end() && it->is_object()) {
        Usage u;
        u.prompt_tokens = u64(*it, "prompt_tokens");
        u.completion_tokens = u64(*it, "completion_tokens");
        if (auto d = it->find("prompt_tokens_details"); d != it->end() && d->is_object())
            u.cached_tokens = u64(*d, "cached_tokens");
        usage_ = u;
        return;
    }
    if (auto t = j.find("timings"); t != j.end() && t->is_object() && !usage_) {
        // llama.cpp: prompt_n tokens processed, cache_n reused, predicted_n generated
        Usage u;
        u.cached_tokens = u64(*t, "cache_n");
        u.prompt_tokens = u64(*t, "prompt_n") + u.cached_tokens;
        u.completion_tokens = u64(*t, "predicted_n");
        usage_ = u;
    }
}

void UsageSniffer::finish() {
    if (!active_) return;
    if (sse_) {
        if (!line_.empty()) on_line(line_);
        line_.clear();
    } else if (!json_overflow_ && !json_.empty()) {
        parse_usage_json(json_);
        json_.clear();
    }
}

}  // namespace pg
