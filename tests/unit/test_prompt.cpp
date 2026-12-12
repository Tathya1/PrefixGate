#include <string>

#include "check.hpp"
#include "prompt.hpp"

using namespace pg;

TEST(chat_prompt_is_prefix_of_next_turn) {
    std::string t1 = R"({"model":"m","messages":[{"role":"system","content":"You are helpful."},
                       {"role":"user","content":"Hi"}]})";
    std::string t2 = R"({"model":"m","messages":[{"role":"system","content":"You are helpful."},
                       {"role":"user","content":"Hi"},{"role":"assistant","content":"Hello!"},
                       {"role":"user","content":"Tell me a joke"}],"stream":true,"temperature":0.2})";
    auto a = extract_prompt_text("/v1/chat/completions", t1);
    auto b = extract_prompt_text("/v1/chat/completions", t2);
    CHECK(!a.empty());
    CHECK(b.rfind(a, 0) == 0);  // sampling params and key order don't matter, history does
}

TEST(different_models_do_not_share_prefixes) {
    auto a = extract_prompt_text("/v1/chat/completions", R"({"model":"a","messages":[{"role":"user","content":"x"}]})");
    auto b = extract_prompt_text("/v1/chat/completions", R"({"model":"b","messages":[{"role":"user","content":"x"}]})");
    CHECK(a != b);
    CHECK(a[0] != b[0]);
}

TEST(multimodal_text_parts_are_used) {
    auto t = extract_prompt_text("/v1/chat/completions",
                                 R"({"messages":[{"role":"user","content":[{"type":"text","text":"look"},
                                 {"type":"image_url","image_url":{"url":"http://x"}}]}]})");
    CHECK(t.find("look") != std::string::npos);
    CHECK(t.find("http://x") == std::string::npos);
}

TEST(tools_are_part_of_the_prefix) {
    auto a = extract_prompt_text("/v1/chat/completions", R"({"tools":[{"name":"a"}],"messages":[]})");
    auto b = extract_prompt_text("/v1/chat/completions", R"({"tools":[{"name":"b"}],"messages":[]})");
    CHECK(a != b);
}

TEST(completions_prompt_string_and_array) {
    CHECK(extract_prompt_text("/v1/completions", R"({"prompt":"abc"})").find("abc") != std::string::npos);
    CHECK(extract_prompt_text("/v1/completions?x=1", R"({"prompt":["abc","def"]})").find("abc") != std::string::npos);
}

TEST(bad_input_gives_empty) {
    CHECK(extract_prompt_text("/v1/chat/completions", "not json").empty());
    CHECK(extract_prompt_text("/v1/chat/completions", R"({"messages":"nope"})").empty());
    CHECK(extract_prompt_text("/v1/embeddings", R"({"input":"x"})").empty());
    CHECK(extract_prompt_text("/v1/completions", R"({"prompt":42})").empty());
}
