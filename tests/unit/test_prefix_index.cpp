#include <random>
#include <string>
#include <vector>

#include "check.hpp"
#include "prefix_index.hpp"

using namespace pg;

static std::vector<uint64_t> blocks_of(const std::string& s) { return chain_hash_blocks(s, 4); }

TEST(chain_hash_ignores_partial_block_and_is_prefix_stable) {
    auto a = chain_hash_blocks("aaaabbbbcc", 4);
    CHECK_EQ(a.size(), 2u);
    auto b = chain_hash_blocks("aaaabbbbccccdddd", 4);
    CHECK_EQ(b.size(), 4u);
    CHECK(a[0] == b[0] && a[1] == b[1]);  // shared prefix -> identical leading hashes
}

TEST(chain_hash_depends_on_everything_before) {
    // Same second block, different first block: second hashes must differ (a KV block is only
    // reusable if every earlier block matches).
    auto a = chain_hash_blocks("xxxxSAME", 4);
    auto b = chain_hash_blocks("yyyySAME", 4);
    CHECK(a[1] != b[1]);
}

TEST(match_finds_longest_prefix_per_upstream) {
    PrefixIndex idx(3, 1000);
    idx.insert(blocks_of("sys_prompt__turn1___"), 0, 1);  // 5 blocks on upstream 0
    idx.insert(blocks_of("sys_prompt__other___"), 1, 2);  // shares 3 blocks, on upstream 1
    auto m = idx.match(blocks_of("sys_prompt__turn1___turn2___"));
    CHECK_EQ(m[0], 5u);
    CHECK_EQ(m[1], 3u);
    CHECK_EQ(m[2], 0u);
    std::string why;
    CHECK(idx.check_invariants(&why));
}

TEST(no_match_for_unrelated_prompt) {
    PrefixIndex idx(2, 1000);
    idx.insert(blocks_of("aaaabbbbcccc"), 0, 1);
    auto m = idx.match(blocks_of("zzzzbbbbcccc"));
    CHECK_EQ(m[0], 0u);
}

TEST(eviction_removes_least_recently_used_tail_first) {
    // Capacity 10 blocks; evicts when > 11, down to 9.
    PrefixIndex idx(1, 10);
    idx.insert(blocks_of("SHAREDSHAREDcvA_xxxx"), 0, 1);  // 5 blocks
    idx.insert(blocks_of("SHAREDSHAREDcvB_xxxx"), 0, 2);  // +2 blocks = 7
    idx.insert(blocks_of("SHAREDSHAREDcvC_xxxx"), 0, 3);  // +2 = 9
    idx.insert(blocks_of("SHAREDSHAREDcvB_xxxx"), 0, 4);  // touch B
    idx.insert(blocks_of("SHAREDSHAREDcvD_xxxx"), 0, 5);  // +2 = 11 (not over 11 yet)
    idx.insert(blocks_of("SHAREDSHAREDcvE_xxxx"), 0, 6);  // +2 = 13 -> evict down to 9
    CHECK(idx.blocks_held(0) <= 9u);
    CHECK(idx.evictions() >= 4u);
    // A (oldest) and C were evicted before B (touched at t=4); the shared system prompt survives.
    CHECK_EQ(idx.match(blocks_of("SHAREDSHAREDcvA_xxxx"))[0], 3u);
    CHECK_EQ(idx.match(blocks_of("SHAREDSHAREDcvB_xxxx"))[0], 5u);
    CHECK_EQ(idx.match(blocks_of("SHAREDSHAREDcvE_xxxx"))[0], 5u);
    std::string why;
    CHECK(idx.check_invariants(&why));
}

TEST(clear_upstream_keeps_others) {
    PrefixIndex idx(2, 1000);
    idx.insert(blocks_of("aaaabbbbcccc"), 0, 1);
    idx.insert(blocks_of("aaaabbbbdddd"), 1, 2);
    idx.clear_upstream(0);
    CHECK_EQ(idx.blocks_held(0), 0u);
    CHECK_EQ(idx.match(blocks_of("aaaabbbbcccc"))[0], 0u);
    CHECK_EQ(idx.match(blocks_of("aaaabbbbdddd"))[1], 3u);
    CHECK_EQ(idx.node_count(), 3u);  // the cccc branch is gone
    std::string why;
    CHECK(idx.check_invariants(&why));
}

TEST(randomised_operations_keep_invariants) {
    // Random conversations over a small alphabet so prefixes collide often; tight capacity forces
    // constant eviction. Invariants are checked after every operation.
    std::mt19937 rng(12345);
    PrefixIndex idx(4, 64);
    std::vector<std::string> convs(30);
    for (auto& c : convs) c = "SYS:" + std::string(1, static_cast<char>('a' + rng() % 3));
    std::string why;
    bool ok = true;
    for (uint64_t t = 1; t <= 4000 && ok; ++t) {
        auto& c = convs[rng() % convs.size()];
        for (int k = 0; k < 4; ++k) c += static_cast<char>('a' + rng() % 3);  // conversation grows
        if (c.size() > 160) c.resize(8);                                       // ... or restarts
        auto u = rng() % 4;
        if (rng() % 500 == 0) idx.clear_upstream(u);
        idx.insert(chain_hash_blocks(c, 4), u, t);
        CHECK(idx.blocks_held(u) <= 64u + 64u / 10u);
        ok = idx.check_invariants(&why);
    }
    CHECK(ok);
    if (!ok) std::cerr << "    invariant violated: " << why << '\n';
}
