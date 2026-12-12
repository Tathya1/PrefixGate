// Reads what the gateway needs from an OpenAI-style request body, parsing the JSON once.
#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace pg {

struct RequestInfo {
    bool is_generation = false;  // /v1/chat/completions or /v1/completions with a parsable body
    // Text whose prefix a model server would cache: for chat, the model name, any tool definitions, then
    // each message as "<role>\n<content>\n" in order (text parts of multimodal content concatenated);
    // for completions, the model name then the prompt (first element if it is an array). The exact chat
    // template differs per model, but routing only needs a deterministic serialisation in which a
    // conversation's earlier turns form a prefix of later ones. Empty if there is no usable prompt.
    std::string prompt;
    uint64_t max_tokens = 0;  // max_tokens / max_completion_tokens; 0 if absent
    bool stream = false;
    bool include_usage = false;  // stream_options.include_usage already requested by the client
};

RequestInfo analyze_request(std::string_view path, std::string_view body);

// Convenience for routing code and tests.
std::string extract_prompt_text(std::string_view path, std::string_view body);

// Rough prompt size in tokens (~4 characters per token for English). Used only for reservations.
inline uint64_t estimate_tokens(std::size_t chars) { return (chars + 3) / 4; }

// Returns `body` with "stream_options": {"include_usage": true} added, so streamed responses end with a
// usage chunk the gateway can meter. Returns an empty string if the body is not a JSON object.
std::string with_stream_usage(std::string_view body);

}  // namespace pg
