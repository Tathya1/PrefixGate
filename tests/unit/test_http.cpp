#include <string>

#include "check.hpp"
#include "http.hpp"

using namespace pg::http;

TEST(parses_simple_get) {
    Request r;
    std::string in = "GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n";
    auto res = parse_request(in, r);
    CHECK(res.status == ParseStatus::kComplete);
    CHECK_EQ(res.consumed, in.size());
    CHECK_EQ(r.method, std::string("GET"));
    CHECK_EQ(r.target, std::string("/healthz"));
    CHECK(r.keep_alive());
}

TEST(waits_for_full_header_and_body) {
    Request r;
    std::string full = "POST /v1/chat/completions HTTP/1.1\r\nContent-Length: 11\r\n\r\nhello world";
    for (std::size_t cut = 0; cut < full.size(); ++cut) {
        auto res = parse_request(std::string_view(full).substr(0, cut), r);
        CHECK(res.status == ParseStatus::kIncomplete);
    }
    auto res = parse_request(full, r);
    CHECK(res.status == ParseStatus::kComplete);
    CHECK_EQ(r.body, std::string("hello world"));
    CHECK_EQ(r.content_length, 11u);
}

TEST(header_lookup_is_case_insensitive_and_trimmed) {
    Request r;
    auto res = parse_request("GET / HTTP/1.1\r\nX-Request-ID:   abc  \r\nconnection: Close\r\n\r\n", r);
    CHECK(res.status == ParseStatus::kComplete);
    CHECK(r.header("x-request-id").has_value());
    CHECK_EQ(std::string(*r.header("X-REQUEST-ID")), std::string("abc"));
    CHECK(!r.keep_alive());
}

TEST(http10_defaults_to_close) {
    Request r;
    parse_request("GET / HTTP/1.0\r\n\r\n", r);
    CHECK(!r.keep_alive());
}

TEST(rejects_bad_request_lines) {
    Request r;
    for (const char* bad : {"GET\r\n\r\n", "GET /  HTTP/1.1\r\n\r\n", "GET / HTTP/2.0\r\n\r\n", "G(T / HTTP/1.1\r\n\r\n"}) {
        auto res = parse_request(bad, r);
        CHECK(res.status == ParseStatus::kError);
        CHECK_EQ(res.error_code, 400);
    }
}

TEST(rejects_chunked_request_body) {
    Request r;
    auto res = parse_request("POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n", r);
    CHECK(res.status == ParseStatus::kError);
    CHECK_EQ(res.error_code, 501);
}

TEST(rejects_conflicting_content_length) {
    Request r;
    auto res = parse_request("POST / HTTP/1.1\r\nContent-Length: 3\r\nContent-Length: 4\r\n\r\nabcd", r);
    CHECK(res.status == ParseStatus::kError);
    CHECK_EQ(res.error_code, 400);
    auto res2 = parse_request("POST / HTTP/1.1\r\nContent-Length: 3x\r\n\r\nabc", r);
    CHECK(res2.status == ParseStatus::kError);
}

TEST(rejects_oversized_headers_and_body) {
    Request r;
    std::string big = "GET / HTTP/1.1\r\nX-Big: " + std::string(kMaxHeaderBytes + 10, 'a');
    auto res = parse_request(big, r);
    CHECK(res.status == ParseStatus::kError);
    CHECK_EQ(res.error_code, 431);
    auto res2 = parse_request("POST / HTTP/1.1\r\nContent-Length: 999999999\r\n\r\n", r);
    CHECK(res2.status == ParseStatus::kError);
    CHECK_EQ(res2.error_code, 413);
}

TEST(rejects_obsolete_line_folding) {
    Request r;
    auto res = parse_request("GET / HTTP/1.1\r\nX-A: 1\r\n  continued\r\n\r\n", r);
    CHECK(res.status == ParseStatus::kError);
}

TEST(parses_response_head) {
    ResponseHead h;
    CHECK(parse_response_head("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nX: y\r\n\r\n", h));
    CHECK_EQ(h.status, 200);
    CHECK_EQ(h.reason, std::string("OK"));
    CHECK_EQ(h.headers.size(), 2u);
    CHECK(!parse_response_head("HTTP/1.1 abc OK\r\n\r\n", h));
    CHECK(!parse_response_head("SPDY 200 OK\r\n\r\n", h));
}

TEST(hop_by_hop_headers) {
    CHECK(is_hop_by_hop("Connection"));
    CHECK(is_hop_by_hop("transfer-encoding"));
    CHECK(!is_hop_by_hop("Content-Type"));
    CHECK(!is_hop_by_hop("Authorization"));
}

TEST(local_json_response_has_length) {
    auto r = make_json_response(503, "{}");
    CHECK(r.rfind("HTTP/1.1 503 Service Unavailable\r\n", 0) == 0);
    CHECK(r.find("Content-Length: 2\r\n") != std::string::npos);
    CHECK(r.size() >= 2 && r.substr(r.size() - 2) == "{}");
}
