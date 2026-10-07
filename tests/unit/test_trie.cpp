#include <gtest/gtest.h>

#include <algorithm>
#include <string>
#include <string_view>
#include <vector>

#include "socket/trie.hpp"

using mq::detail::Trie;

namespace {
std::span<const unsigned char> b(std::string_view s) {
    return {reinterpret_cast<const unsigned char*>(s.data()), s.size()};
}
} // namespace

TEST(Trie, PrefixMatching) {
    Trie<int> t;
    t[b("a")] = 1;
    t[b("ab")] = 2;
    t[b("b")] = 3;
    std::vector<int> hits;
    t.match(b("abc"), [&](int& v) {
        if (v) hits.push_back(v);
        return true;
    });
    EXPECT_EQ(hits, (std::vector<int>{1, 2}));
}

TEST(Trie, EmptySubscriptionMatchesAll) {
    Trie<int> t;
    t[b("")] = 7;
    int hits = 0;
    t.match(b("anything"), [&](int& v) {
        hits += v;
        return true;
    });
    EXPECT_EQ(hits, 7);
}

TEST(Trie, PruneAndForEach) {
    Trie<int> t;
    t[b("abc")] = 1;
    t[b("abd")] = 1;
    t[b("abc")] = 0;
    t.prune([](int v) { return v == 0; });
    EXPECT_EQ(t.find(b("abc")), nullptr);
    ASSERT_NE(t.find(b("abd")), nullptr);
    std::vector<std::string> keys;
    t.for_each([&](std::string_view k, int& v) {
        if (v) keys.emplace_back(k);
    });
    EXPECT_EQ(keys, (std::vector<std::string>{"abd"}));
}

TEST(Trie, BinaryKeys) {
    Trie<int> t;
    const std::string key("\x00\xff\x01", 3);
    t[b(key)] = 5;
    int found = 0;
    t.match(b(key + "tail"), [&](int& v) {
        found += v;
        return true;
    });
    EXPECT_EQ(found, 5);
}
