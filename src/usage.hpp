// Observes an upstream response body as it streams through, to learn how many tokens it used.
//
// The bytes relayed to the client are never modified; the sniffer works on a copy. It undoes chunked
// transfer framing itself (incrementally, across arbitrary read boundaries), then either
//   * for text/event-stream: splits SSE lines and reads `usage` from any `data:` event that has one
//     (OpenAI sends it in the final chunk when stream_options.include_usage is set), and counts content
//     events as a fallback estimate of completion tokens; or
//   * for JSON: buffers the body (bounded) and reads `usage` once the body is complete.
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace pg {

struct Usage {
    uint64_t prompt_tokens = 0;
    uint64_t completion_tokens = 0;
    uint64_t cached_tokens = 0;
    uint64_t total() const { return prompt_tokens + completion_tokens; }
};

class UsageSniffer {
public:
    void begin(bool chunked, bool event_stream);
    void feed(std::string_view raw);
    void finish();  // body complete: parse a buffered JSON body

    const std::optional<Usage>& usage() const { return usage_; }
    uint64_t content_events() const { return content_events_; }  // SSE chunks carrying choices
    bool active() const { return active_; }

    static constexpr std::size_t kMaxJsonBody = 4 << 20;  // bigger bodies are not metered exactly
    static constexpr std::size_t kMaxLine = 1 << 20;

private:
    void on_body(std::string_view data);
    void on_line(std::string_view line);
    void parse_usage_json(std::string_view json);

    bool active_ = false;
    bool chunked_ = false;
    bool sse_ = false;

    // chunked decoder state
    enum class CState : uint8_t { kSize, kData, kDataCrlf, kTrailer, kDone };
    CState cstate_ = CState::kSize;
    std::string size_line_;
    uint64_t chunk_left_ = 0;
    std::size_t crlf_left_ = 0;
    std::string trailer_line_;

    std::string line_;  // partial SSE line
    std::string json_;  // buffered JSON body
    bool json_overflow_ = false;

    std::optional<Usage> usage_;
    uint64_t content_events_ = 0;
};

}  // namespace pg
