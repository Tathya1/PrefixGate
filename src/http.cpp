#include "http.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>

namespace pg::http {
namespace {

std::string_view trim(std::string_view s) {
    while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) s.remove_prefix(1);
    while (!s.empty() && (s.back() == ' ' || s.back() == '\t' || s.back() == '\r')) s.remove_suffix(1);
    return s;
}

bool is_token_char(char c) {
    // RFC 9110 tchar
    if (std::isalnum(static_cast<unsigned char>(c))) return true;
    switch (c) {
        case '!': case '#': case '$': case '%': case '&': case '\'': case '*': case '+':
        case '-': case '.': case '^': case '_': case '`': case '|': case '~':
            return true;
        default:
            return false;
    }
}

// Splits the header block (after the first line, before the blank line) into headers.
bool parse_header_lines(std::string_view block, std::vector<Header>& out) {
    while (!block.empty()) {
        auto eol = block.find("\r\n");
        std::string_view line = block.substr(0, eol);
        block = (eol == std::string_view::npos) ? std::string_view{} : block.substr(eol + 2);
        if (line.empty()) continue;
        if (line.front() == ' ' || line.front() == '\t') return false;  // obsolete line folding
        auto colon = line.find(':');
        if (colon == std::string_view::npos || colon == 0) return false;
        std::string_view name = line.substr(0, colon);
        if (!std::all_of(name.begin(), name.end(), is_token_char)) return false;
        out.push_back(Header{std::string(name), std::string(trim(line.substr(colon + 1)))});
    }
    return true;
}

}  // namespace

bool iequals(std::string_view a, std::string_view b) {
    if (a.size() != b.size()) return false;
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (std::tolower(static_cast<unsigned char>(a[i])) != std::tolower(static_cast<unsigned char>(b[i])))
            return false;
    }
    return true;
}

bool is_hop_by_hop(std::string_view name) {
    static constexpr std::string_view kHop[] = {
        "connection", "keep-alive", "proxy-connection", "proxy-authenticate", "proxy-authorization",
        "te", "trailer", "transfer-encoding", "upgrade"};
    for (auto h : kHop)
        if (iequals(name, h)) return true;
    return false;
}

std::optional<std::string_view> Request::header(std::string_view name) const {
    for (const auto& h : headers)
        if (iequals(h.name, name)) return std::string_view(h.value);
    return std::nullopt;
}

bool Request::keep_alive() const {
    auto c = header("connection");
    if (version == "HTTP/1.0") return c && iequals(*c, "keep-alive");
    return !(c && iequals(*c, "close"));
}

std::size_t find_header_end(std::string_view buf) {
    auto p = buf.find("\r\n\r\n");
    return p == std::string_view::npos ? std::string_view::npos : p + 4;
}

RequestParseResult parse_request(std::string_view buf, Request& out) {
    RequestParseResult r;
    auto head_end = find_header_end(buf);
    if (head_end == std::string_view::npos) {
        if (buf.size() > kMaxHeaderBytes) {
            r.status = ParseStatus::kError;
            r.error_code = 431;
            r.error = "request header block too large";
        }
        return r;  // incomplete
    }
    if (head_end > kMaxHeaderBytes) {
        r.status = ParseStatus::kError;
        r.error_code = 431;
        r.error = "request header block too large";
        return r;
    }

    std::string_view head = buf.substr(0, head_end - 4);
    auto eol = head.find("\r\n");
    std::string_view line = head.substr(0, eol);
    std::string_view rest = eol == std::string_view::npos ? std::string_view{} : head.substr(eol + 2);

    // request-line = method SP request-target SP HTTP-version
    auto sp1 = line.find(' ');
    auto sp2 = sp1 == std::string_view::npos ? sp1 : line.find(' ', sp1 + 1);
    if (sp1 == std::string_view::npos || sp2 == std::string_view::npos || line.find(' ', sp2 + 1) != std::string_view::npos) {
        r.status = ParseStatus::kError;
        r.error_code = 400;
        r.error = "malformed request line";
        return r;
    }
    Request req;
    req.method = std::string(line.substr(0, sp1));
    req.target = std::string(line.substr(sp1 + 1, sp2 - sp1 - 1));
    req.version = std::string(line.substr(sp2 + 1));
    if (req.method.empty() || !std::all_of(req.method.begin(), req.method.end(), is_token_char) ||
        req.target.empty() || (req.version != "HTTP/1.1" && req.version != "HTTP/1.0")) {
        r.status = ParseStatus::kError;
        r.error_code = 400;
        r.error = "malformed request line";
        return r;
    }
    if (!parse_header_lines(rest, req.headers)) {
        r.status = ParseStatus::kError;
        r.error_code = 400;
        r.error = "malformed header";
        return r;
    }
    if (auto te = req.header("transfer-encoding")) {
        (void)te;
        r.status = ParseStatus::kError;
        r.error_code = 501;
        r.error = "chunked request bodies are not supported";
        return r;
    }
    std::size_t clen = 0;
    int cl_count = 0;
    for (const auto& h : req.headers) {
        if (!iequals(h.name, "content-length")) continue;
        std::size_t v = 0;
        auto [p, ec] = std::from_chars(h.value.data(), h.value.data() + h.value.size(), v);
        if (ec != std::errc{} || p != h.value.data() + h.value.size()) {
            r.status = ParseStatus::kError;
            r.error_code = 400;
            r.error = "bad content-length";
            return r;
        }
        if (cl_count++ > 0 && v != clen) {  // conflicting duplicates: request smuggling guard
            r.status = ParseStatus::kError;
            r.error_code = 400;
            r.error = "conflicting content-length";
            return r;
        }
        clen = v;
    }
    if (clen > kMaxBodyBytes) {
        r.status = ParseStatus::kError;
        r.error_code = 413;
        r.error = "request body too large";
        return r;
    }
    if (buf.size() < head_end + clen) return r;  // body incomplete

    req.content_length = clen;
    req.body = std::string(buf.substr(head_end, clen));
    out = std::move(req);
    r.status = ParseStatus::kComplete;
    r.consumed = head_end + clen;
    return r;
}

bool parse_response_head(std::string_view head, ResponseHead& out) {
    if (head.size() >= 4 && head.substr(head.size() - 4) == "\r\n\r\n") head.remove_suffix(4);
    auto eol = head.find("\r\n");
    std::string_view line = head.substr(0, eol);
    std::string_view rest = eol == std::string_view::npos ? std::string_view{} : head.substr(eol + 2);
    auto sp1 = line.find(' ');
    if (sp1 == std::string_view::npos) return false;
    out.version = std::string(line.substr(0, sp1));
    if (out.version.rfind("HTTP/1.", 0) != 0) return false;
    auto code_sv = line.substr(sp1 + 1, 3);
    int code = 0;
    auto [p, ec] = std::from_chars(code_sv.data(), code_sv.data() + code_sv.size(), code);
    if (ec != std::errc{} || p != code_sv.data() + code_sv.size() || code < 100 || code > 999) return false;
    out.status = code;
    out.reason = line.size() > sp1 + 5 ? std::string(line.substr(sp1 + 5)) : std::string{};
    out.headers.clear();
    return parse_header_lines(rest, out.headers);
}

std::string status_reason(int code) {
    switch (code) {
        case 200: return "OK";
        case 400: return "Bad Request";
        case 404: return "Not Found";
        case 405: return "Method Not Allowed";
        case 413: return "Content Too Large";
        case 429: return "Too Many Requests";
        case 431: return "Request Header Fields Too Large";
        case 500: return "Internal Server Error";
        case 501: return "Not Implemented";
        case 502: return "Bad Gateway";
        case 503: return "Service Unavailable";
        case 504: return "Gateway Timeout";
        default: return "Unknown";
    }
}

std::string make_json_response(int code, std::string_view json_body, const std::vector<Header>& extra,
                               bool keep_alive) {
    std::string out;
    out.reserve(128 + json_body.size());
    out += "HTTP/1.1 ";
    out += std::to_string(code);
    out += ' ';
    out += status_reason(code);
    out += "\r\nContent-Type: application/json\r\nContent-Length: ";
    out += std::to_string(json_body.size());
    out += keep_alive ? "\r\nConnection: keep-alive\r\n" : "\r\nConnection: close\r\n";
    for (const auto& h : extra) {
        out += h.name;
        out += ": ";
        out += h.value;
        out += "\r\n";
    }
    out += "\r\n";
    out += json_body;
    return out;
}

}  // namespace pg::http
