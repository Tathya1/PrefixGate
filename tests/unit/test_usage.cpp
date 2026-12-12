#include <random>
#include <string>

#include "check.hpp"
#include "usage.hpp"

using namespace pg;

static std::string chunked(const std::string& body, std::mt19937& rng) {
    std::string out;
    std::size_t i = 0;
    while (i < body.size()) {
        std::size_t n = std::min<std::size_t>(body.size() - i, 1 + rng() % 40);
        char hex[16];
        std::snprintf(hex, sizeof(hex), "%zx", n);
        out += hex;
        if (rng() % 4 == 0) out += ";ext=1";  // chunk extensions must be ignored
        out += "\r\n" + body.substr(i, n) + "\r\n";
        i += n;
    }
    return out + "0\r\n\r\n";
}

static void feed_randomly(UsageSniffer& s, const std::string& raw, std::mt19937& rng) {
    std::size_t i = 0;
    while (i < raw.size()) {
        std::size_t n = std::min<std::size_t>(raw.size() - i, 1 + rng() % 13);
        s.feed(std::string_view(raw).substr(i, n));
        i += n;
    }
    s.finish();
}

static const std::string kSse =
    "data: {\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\n"
    "data: {\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\r\n\r\n"
    ": keep-alive comment\n\n"
    "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":120,\"completion_tokens\":2,"
    "\"prompt_tokens_details\":{\"cached_tokens\":96}}}\n\n"
    "data: [DONE]\n\n";

TEST(sse_usage_from_final_chunk) {
    UsageSniffer s;
    s.begin(false, true);
    s.feed(kSse);
    s.finish();
    CHECK(s.usage().has_value());
    CHECK_EQ(s.usage()->prompt_tokens, 120u);
    CHECK_EQ(s.usage()->completion_tokens, 2u);
    CHECK_EQ(s.usage()->cached_tokens, 96u);
    CHECK_EQ(s.content_events(), 2u);
}

TEST(sse_usage_survives_any_split_and_chunked_framing) {
    std::mt19937 rng(99);
    for (int trial = 0; trial < 300; ++trial) {
        bool use_chunked = trial % 2 == 0;
        std::string raw = use_chunked ? chunked(kSse, rng) : kSse;
        UsageSniffer s;
        s.begin(use_chunked, true);
        feed_randomly(s, raw, rng);
        CHECK(s.usage().has_value() && s.usage()->total() == 122u);
        CHECK_EQ(s.content_events(), 2u);
    }
}

TEST(json_body_usage) {
    std::mt19937 rng(5);
    std::string body = R"({"id":"x","choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":7,"completion_tokens":3}})";
    for (bool ch : {false, true}) {
        UsageSniffer s;
        s.begin(ch, false);
        feed_randomly(s, ch ? chunked(body, rng) : body, rng);
        CHECK(s.usage().has_value());
        CHECK_EQ(s.usage()->total(), 10u);
    }
}

TEST(llama_cpp_timings_are_understood) {
    UsageSniffer s;
    s.begin(false, true);
    s.feed("data: {\"choices\":[],\"timings\":{\"prompt_n\":20,\"cache_n\":80,\"predicted_n\":5}}\n\n");
    s.finish();
    CHECK(s.usage().has_value());
    CHECK_EQ(s.usage()->prompt_tokens, 100u);
    CHECK_EQ(s.usage()->cached_tokens, 80u);
    CHECK_EQ(s.usage()->completion_tokens, 5u);
}

TEST(no_usage_and_garbage_are_harmless) {
    UsageSniffer s;
    s.begin(false, true);
    s.feed("data: {\"choices\":[{\"delta\":{}}]}\n\ndata: not json \"usage\"\n\n");
    s.finish();
    CHECK(!s.usage().has_value());
    UsageSniffer bad;
    bad.begin(true, true);
    bad.feed("zz\r\nnot chunked at all");  // invalid chunk size: sniffer stops, never throws
    bad.finish();
    CHECK(!bad.active());
    CHECK(!bad.usage().has_value());
}

TEST(json_overflow_is_not_metered) {
    UsageSniffer s;
    s.begin(false, false);
    std::string big(UsageSniffer::kMaxJsonBody + 10, ' ');
    s.feed(big);
    s.feed(R"({"usage":{"prompt_tokens":1,"completion_tokens":1}})");
    s.finish();
    CHECK(!s.usage().has_value());
}
