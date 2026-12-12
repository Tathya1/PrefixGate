#include "prompt.hpp"

#include <nlohmann/json.hpp>

namespace pg {
namespace {

void append_content(const nlohmann::json& content, std::string& out) {
    if (content.is_string()) {
        out += content.get_ref<const std::string&>();
    } else if (content.is_array()) {
        for (const auto& part : content) {
            if (part.is_object()) {
                auto t = part.find("text");
                if (t != part.end() && t->is_string()) out += t->get_ref<const std::string&>();
            } else if (part.is_string()) {
                out += part.get_ref<const std::string&>();
            }
        }
    }
}

bool starts_with(std::string_view s, std::string_view p) { return s.substr(0, p.size()) == p; }

uint64_t uint_field(const nlohmann::json& j, const char* name) {
    auto it = j.find(name);
    if (it == j.end()) return 0;
    if (it->is_number_unsigned()) return it->get<uint64_t>();
    if (it->is_number_integer()) return it->get<int64_t>() > 0 ? static_cast<uint64_t>(it->get<int64_t>()) : 0;
    return 0;
}

}  // namespace

RequestInfo analyze_request(std::string_view path, std::string_view body) {
    RequestInfo info;
    auto q = path.find('?');
    if (q != std::string_view::npos) path = path.substr(0, q);
    const bool chat = starts_with(path, "/v1/chat/completions");
    const bool completion = !chat && starts_with(path, "/v1/completions");
    if (!chat && !completion) return info;

    nlohmann::json j = nlohmann::json::parse(body.begin(), body.end(), /*cb=*/nullptr, /*allow_exceptions=*/false);
    if (!j.is_object()) return info;
    info.is_generation = true;
    info.max_tokens = uint_field(j, "max_tokens");
    if (info.max_tokens == 0) info.max_tokens = uint_field(j, "max_completion_tokens");
    if (auto s = j.find("stream"); s != j.end() && s->is_boolean()) info.stream = s->get<bool>();
    if (auto so = j.find("stream_options"); so != j.end() && so->is_object()) {
        auto iu = so->find("include_usage");
        info.include_usage = iu != so->end() && iu->is_boolean() && iu->get<bool>();
    }

    std::string out;
    out.reserve(body.size());
    if (auto m = j.find("model"); m != j.end() && m->is_string()) out += m->get_ref<const std::string&>();
    out += '\x1e';
    if (chat) {
        if (auto tools = j.find("tools"); tools != j.end() && !tools->is_null()) {
            out += tools->dump();  // deterministic: nlohmann keeps object keys sorted
            out += '\x1e';
        }
        auto msgs = j.find("messages");
        if (msgs == j.end() || !msgs->is_array()) return info;
        for (const auto& m : *msgs) {
            if (!m.is_object()) continue;
            if (auto r = m.find("role"); r != m.end() && r->is_string()) out += r->get_ref<const std::string&>();
            out += '\n';
            if (auto c = m.find("content"); c != m.end()) append_content(*c, out);
            out += '\n';
        }
    } else {
        auto p = j.find("prompt");
        if (p == j.end()) return info;
        if (p->is_string()) {
            out += p->get_ref<const std::string&>();
        } else if (p->is_array() && !p->empty() && (*p)[0].is_string()) {
            out += (*p)[0].get_ref<const std::string&>();
        } else {
            return info;
        }
    }
    info.prompt = std::move(out);
    return info;
}

std::string extract_prompt_text(std::string_view path, std::string_view body) {
    return analyze_request(path, body).prompt;
}

std::string with_stream_usage(std::string_view body) {
    nlohmann::json j = nlohmann::json::parse(body.begin(), body.end(), nullptr, false);
    if (!j.is_object()) return {};
    j["stream_options"]["include_usage"] = true;
    return j.dump();
}

}  // namespace pg
