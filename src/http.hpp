// Minimal, incremental HTTP/1.1 parsing for a reverse proxy.
// Requests: request line + headers + Content-Length body (chunked request bodies are rejected).
// Responses: only the header block is parsed, so the body can be streamed through untouched (SSE).
#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace pg::http {

struct Header {
    std::string name;   // as received
    std::string value;  // trimmed
};

enum class ParseStatus { kIncomplete, kComplete, kError };

struct Request {
    std::string method;
    std::string target;   // path + query
    std::string version;  // "HTTP/1.1"
    std::vector<Header> headers;
    std::string body;
    std::size_t content_length = 0;

    // Case-insensitive lookup of the first header with this name.
    std::optional<std::string_view> header(std::string_view name) const;
    bool keep_alive() const;
};

struct RequestParseResult {
    ParseStatus status = ParseStatus::kIncomplete;
    std::size_t consumed = 0;  // bytes of input used by a complete request
    int error_code = 0;        // HTTP status to return on kError (400, 413, 431, 501)
    std::string error;         // human-readable reason
};

inline constexpr std::size_t kMaxHeaderBytes = 64 * 1024;
inline constexpr std::size_t kMaxBodyBytes = 16 * 1024 * 1024;

// Try to parse one complete request from the front of `buf`.
RequestParseResult parse_request(std::string_view buf, Request& out);

struct ResponseHead {
    std::string version;
    int status = 0;
    std::string reason;
    std::vector<Header> headers;
};

// Parse a response status line + headers. `head` must end at (and include) the blank line.
bool parse_response_head(std::string_view head, ResponseHead& out);

// Position just past "\r\n\r\n", or npos.
std::size_t find_header_end(std::string_view buf);

bool iequals(std::string_view a, std::string_view b);

// Hop-by-hop headers (RFC 9110 §7.6.1) must not be forwarded by a proxy.
bool is_hop_by_hop(std::string_view name);

std::string status_reason(int code);

// Build a small complete response with a JSON body.
std::string make_json_response(int code, std::string_view json_body, const std::vector<Header>& extra = {},
                               bool keep_alive = false);

}  // namespace pg::http
