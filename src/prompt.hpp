// Turns an OpenAI-style request body into the text whose prefix a model server would cache.
#pragma once

#include <string>
#include <string_view>

namespace pg {

// For /v1/chat/completions: the model name, any tool definitions, then each message as
// "<role>\n<content>\n" in order (text parts of multimodal content are concatenated).
// For /v1/completions: the model name then the prompt (first element if it is an array).
// The exact chat template differs per model, but what matters for routing is that the
// serialisation is deterministic and that a conversation's earlier turns form a prefix of later ones.
// Returns an empty string if the body is not JSON or has no prompt (routing then falls back to load).
std::string extract_prompt_text(std::string_view path, std::string_view body);

}  // namespace pg
