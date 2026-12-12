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

}  // namespace

std::string extract_prompt_text(std::string_view path, std::string_view body) {
    auto q = path.find('?');
    if (q != std::string_view::npos) path = path.substr(0, q);
    const bool chat = starts_with(path, "/v1/chat/completions");
    const bool completion = !chat && starts_with(path, "/v1/completions");
    if (!chat && !completion) return {};

    nlohmann::json j = nlohmann::json::parse(body.begin(), body.end(), /*cb=*/nullptr, /*allow_exceptions=*/false);
    if (!j.is_object()) return {};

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
        if (msgs == j.end() || !msgs->is_array()) return {};
        for (const auto& m : *msgs) {
            if (!m.is_object()) continue;
            if (auto r = m.find("role"); r != m.end() && r->is_string()) out += r->get_ref<const std::string&>();
            out += '\n';
            if (auto c = m.find("content"); c != m.end()) append_content(*c, out);
            out += '\n';
        }
    } else {
        auto p = j.find("prompt");
        if (p == j.end()) return {};
        if (p->is_string()) {
            out += p->get_ref<const std::string&>();
        } else if (p->is_array() && !p->empty() && (*p)[0].is_string()) {
            out += (*p)[0].get_ref<const std::string&>();
        } else {
            return {};
        }
    }
    return out;
}

}  // namespace pg
