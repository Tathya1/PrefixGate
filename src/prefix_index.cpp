#include "prefix_index.hpp"

#include <algorithm>
#include <queue>

namespace pg {
namespace {

// FNV-1a over the block, then splitmix64 to combine with the previous chain hash. Not cryptographic:
// an adversarial collision only causes a sub-optimal routing decision, never a wrong response.
uint64_t fnv1a(std::string_view s) {
    uint64_t h = 1469598103934665603ULL;
    for (unsigned char c : s) {
        h ^= c;
        h *= 1099511628211ULL;
    }
    return h;
}

uint64_t mix(uint64_t x) {
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}

}  // namespace

std::vector<uint64_t> chain_hash_blocks(std::string_view text, std::size_t block_chars) {
    std::vector<uint64_t> out;
    if (block_chars == 0) return out;
    out.reserve(text.size() / block_chars);
    uint64_t h = 0x5047u;  // arbitrary seed
    for (std::size_t off = 0; off + block_chars <= text.size(); off += block_chars) {
        h = mix(h ^ fnv1a(text.substr(off, block_chars)));
        out.push_back(h);
    }
    return out;
}

struct PrefixIndex::Node {
    Node* parent = nullptr;
    uint64_t key = 0;
    std::vector<uint64_t> last_used;  // per upstream; 0 = not present
    std::unordered_map<uint64_t, std::unique_ptr<Node>> children;
};

PrefixIndex::PrefixIndex(std::size_t num_upstreams, std::size_t capacity_blocks_per_upstream)
    : root_(std::make_unique<Node>()),
      num_upstreams_(num_upstreams),
      capacity_(capacity_blocks_per_upstream),
      held_(num_upstreams, 0) {
    root_->last_used.assign(num_upstreams, 0);
}

PrefixIndex::~PrefixIndex() = default;

std::vector<uint32_t> PrefixIndex::match(std::span<const uint64_t> blocks) const {
    std::vector<uint32_t> depth(num_upstreams_, 0);
    const Node* n = root_.get();
    for (std::size_t i = 0; i < blocks.size(); ++i) {
        auto it = n->children.find(blocks[i]);
        if (it == n->children.end()) break;
        n = it->second.get();
        bool any = false;
        for (std::size_t u = 0; u < num_upstreams_; ++u) {
            if (n->last_used[u] != 0) {
                depth[u] = static_cast<uint32_t>(i + 1);
                any = true;
            }
        }
        if (!any) break;  // by the invariant nobody can be present deeper
    }
    return depth;
}

void PrefixIndex::insert(std::span<const uint64_t> blocks, std::size_t upstream, uint64_t now) {
    if (upstream >= num_upstreams_ || blocks.empty()) return;
    if (now == 0) now = 1;  // 0 means "absent"
    Node* n = root_.get();
    for (uint64_t key : blocks) {
        auto& slot = n->children[key];
        if (!slot) {
            slot = std::make_unique<Node>();
            slot->parent = n;
            slot->key = key;
            slot->last_used.assign(num_upstreams_, 0);
            ++nodes_;
        }
        n = slot.get();
        if (n->last_used[upstream] == 0) ++held_[upstream];
        n->last_used[upstream] = now;
    }
    // Hysteresis: evict only when 10% over capacity, down to 90%, so eviction cost is amortised
    // over many inserts instead of paid on every request.
    if (capacity_ > 0 && held_[upstream] > capacity_ + capacity_ / 10) evict(upstream, capacity_ - capacity_ / 10);
}

void PrefixIndex::evict(std::size_t upstream, std::size_t target) {
    // Collect this upstream's leaves (present here, absent in every child), then pop the least recently
    // used. Removing a leaf may turn its parent into a leaf, which is pushed in turn.
    using Item = std::pair<uint64_t, Node*>;
    std::priority_queue<Item, std::vector<Item>, std::greater<>> heap;
    auto is_leaf = [upstream](const Node* n) {
        if (n->last_used[upstream] == 0) return false;
        for (const auto& [k, c] : n->children)
            if (c->last_used[upstream] != 0) return false;
        return true;
    };
    std::vector<Node*> stack{root_.get()};
    while (!stack.empty()) {
        Node* n = stack.back();
        stack.pop_back();
        for (auto& [k, c] : n->children) stack.push_back(c.get());
        if (n != root_.get() && is_leaf(n)) heap.emplace(n->last_used[upstream], n);
    }
    while (held_[upstream] > target && !heap.empty()) {
        Node* n = heap.top().second;
        heap.pop();
        n->last_used[upstream] = 0;
        --held_[upstream];
        ++evictions_;
        Node* p = n->parent;
        // May free n. It cannot free p: by the invariant p still holds `upstream`, so the upward walk in
        // drop_if_empty stops below p and p is safe to inspect afterwards.
        drop_if_empty(n);
        if (p && p != root_.get() && is_leaf(p)) heap.emplace(p->last_used[upstream], p);
    }
}

void PrefixIndex::drop_if_empty(Node* n) {
    while (n && n != root_.get() && n->children.empty() &&
           std::all_of(n->last_used.begin(), n->last_used.end(), [](uint64_t t) { return t == 0; })) {
        Node* p = n->parent;
        p->children.erase(n->key);  // frees n
        --nodes_;
        n = p;
    }
}

void PrefixIndex::clear_upstream(std::size_t upstream) {
    if (upstream >= num_upstreams_) return;
    std::vector<Node*> order;  // post-order so children are dropped before parents
    std::vector<std::pair<Node*, bool>> stack{{root_.get(), false}};
    while (!stack.empty()) {
        auto [n, expanded] = stack.back();
        stack.pop_back();
        if (expanded) {
            order.push_back(n);
            continue;
        }
        stack.emplace_back(n, true);
        for (auto& [k, c] : n->children) stack.emplace_back(c.get(), false);
    }
    for (Node* n : order) n->last_used[upstream] = 0;
    held_[upstream] = 0;
    // `order` is post-order, so every child is visited before its parent. Erase only the node itself
    // (never walk upwards here): its parent is visited later and decides for itself.
    for (Node* n : order) {
        if (n == root_.get() || !n->children.empty()) continue;
        if (std::all_of(n->last_used.begin(), n->last_used.end(), [](uint64_t t) { return t == 0; })) {
            n->parent->children.erase(n->key);
            --nodes_;
        }
    }
}

bool PrefixIndex::check_invariants(std::string* why) const {
    std::vector<std::size_t> held(num_upstreams_, 0);
    std::size_t nodes = 0;
    std::vector<const Node*> stack{root_.get()};
    while (!stack.empty()) {
        const Node* n = stack.back();
        stack.pop_back();
        for (const auto& [k, c] : n->children) {
            if (c->parent != n || c->key != k) {
                if (why) *why = "bad parent/key link";
                return false;
            }
            ++nodes;
            bool any = false;
            for (std::size_t u = 0; u < num_upstreams_; ++u) {
                if (c->last_used[u] == 0) continue;
                any = true;
                ++held[u];
                if (n != root_.get() && n->last_used[u] == 0) {
                    if (why) *why = "upstream present on a node but not on its parent";
                    return false;
                }
            }
            if (!any && c->children.empty()) {
                if (why) *why = "empty leaf node was not removed";
                return false;
            }
            stack.push_back(c.get());
        }
    }
    if (nodes != nodes_) {
        if (why) *why = "node count mismatch";
        return false;
    }
    for (std::size_t u = 0; u < num_upstreams_; ++u) {
        if (held[u] != held_[u]) {
            if (why) *why = "held count mismatch for upstream " + std::to_string(u);
            return false;
        }
    }
    return true;
}

}  // namespace pg
