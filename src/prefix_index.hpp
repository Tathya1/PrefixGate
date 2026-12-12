// Approximate model of which prompt prefixes each upstream holds in its KV cache.
//
// Model servers cache attention state in fixed-size blocks of tokens (vLLM's default block is 16 tokens,
// llm-d's examples use 64). A block can only be reused if *every* block before it matches, so the natural
// key for a block is a chained hash: h_i = H(h_{i-1}, block_i). PrefixGate does the same over fixed-size
// chunks of prompt text (it does not run the model's tokenizer, so this is an approximation).
//
// The index is a radix tree whose edges are block hashes. Each node records, per upstream, when that
// upstream last received a request covering the node. Invariant: if an upstream is present on a node it is
// present on all ancestors (requests always cover a whole prefix), so the longest cached prefix for an
// upstream is simply the deepest node on the request's path where it is present.
//
// Memory is bounded per upstream: when an upstream owns more than `capacity_blocks` nodes, its least
// recently used *leaves* (nodes where no child has it) are evicted first, which keeps the invariant and
// mirrors how a real prefix cache evicts the tail of old conversations before shared system prompts.
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace pg {

// Split text into full blocks of `block_chars` bytes and return their chained hashes.
// A trailing partial block is ignored (it cannot be reused by a server either).
std::vector<uint64_t> chain_hash_blocks(std::string_view text, std::size_t block_chars);

class PrefixIndex {
public:
    PrefixIndex(std::size_t num_upstreams, std::size_t capacity_blocks_per_upstream);
    ~PrefixIndex();
    PrefixIndex(const PrefixIndex&) = delete;
    PrefixIndex& operator=(const PrefixIndex&) = delete;

    // For each upstream: how many leading blocks of `blocks` it is believed to hold.
    std::vector<uint32_t> match(std::span<const uint64_t> blocks) const;

    // Record that `upstream` is about to process `blocks` (so it will cache them). `now` is any
    // monotonically increasing clock (a request counter works and keeps tests deterministic).
    void insert(std::span<const uint64_t> blocks, std::size_t upstream, uint64_t now);

    // Forget everything an upstream holds (e.g. it restarted or was marked unhealthy).
    void clear_upstream(std::size_t upstream);

    std::size_t blocks_held(std::size_t upstream) const { return held_[upstream]; }
    std::size_t node_count() const { return nodes_; }
    uint64_t evictions() const { return evictions_; }
    std::size_t capacity() const { return capacity_; }

    // Verifies the structural invariants (presence is prefix-closed, counters match, no empty nodes).
    // O(nodes); used by tests. Returns false and describes the first violation in `why`.
    bool check_invariants(std::string* why) const;

private:
    struct Node;
    void evict(std::size_t upstream, std::size_t target);
    void drop_if_empty(Node* n);

    std::unique_ptr<Node> root_;
    std::size_t num_upstreams_;
    std::size_t capacity_;
    std::vector<std::size_t> held_;  // nodes owned per upstream
    std::size_t nodes_ = 0;          // nodes excluding the root
    uint64_t evictions_ = 0;
};

}  // namespace pg
