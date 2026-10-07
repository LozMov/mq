#include <gtest/gtest.h>

#include <atomic>
#include <cstring>
#include <thread>
#include <vector>

#include "mq/message.hpp"

using mq::message;
using mq::detail::msg_access;

TEST(Message, EmptyByDefault) {
    message m;
    EXPECT_EQ(m.size(), 0u);
    EXPECT_TRUE(m.empty());
    EXPECT_FALSE(m.more());
}

TEST(Message, InlineAndHeapBoundaries) {
    for (std::size_t size : {std::size_t{0}, std::size_t{1}, message::inline_capacity, message::inline_capacity + 1,
                             std::size_t{4096}, std::size_t{1} << 20}) {
        std::vector<unsigned char> src(size);
        for (std::size_t i = 0; i < size; ++i) src[i] = static_cast<unsigned char>(i * 7);
        message m(src.data(), src.size());
        ASSERT_EQ(m.size(), size);
        EXPECT_EQ(msg_access::is_inline(m), size <= message::inline_capacity);
        if (size) {
            EXPECT_EQ(std::memcmp(m.data(), src.data(), size), 0);
        }

        message moved(std::move(m));
        EXPECT_EQ(moved.size(), size);
        EXPECT_EQ(m.size(), 0u); // NOLINT(bugprone-use-after-move)
        if (size) {
            EXPECT_EQ(std::memcmp(moved.data(), src.data(), size), 0);
        }
    }
}

TEST(Message, StringRoundTrip) {
    message m(std::string_view("hello"));
    EXPECT_EQ(m.to_string_view(), "hello");
    message c = m.copy();
    EXPECT_EQ(c, m);
    EXPECT_NE(c.data(), m.data());
}

TEST(Message, MoreFlag) {
    message m(std::string_view("x"));
    m.set_more(true);
    EXPECT_TRUE(m.more());
    message n(std::move(m));
    EXPECT_TRUE(n.more());
    n.set_more(false);
    EXPECT_FALSE(n.more());
}

TEST(Message, ShareRefcountsHeapBody) {
    message a(1000);
    std::memset(a.data(), 'x', 1000);
    message b = a.share();
    EXPECT_EQ(a.data(), b.data()); // same body
    a = message();
    EXPECT_EQ(b.size(), 1000u);
    EXPECT_EQ(static_cast<const char*>(b.data())[999], 'x');
}

TEST(Message, ZeroCopyFreeCalledExactlyOnce) {
    static int frees = 0;
    frees = 0;
    auto* buf = new char[100];
    {
        message m(buf, 100, [](void* d, void*) {
            delete[] static_cast<char*>(d);
            ++frees;
        });
        message s1 = m.share();
        message s2 = s1.share();
        EXPECT_EQ(s2.data(), buf);
    }
    EXPECT_EQ(frees, 1);
}

TEST(Message, FanOutAddRefs) {
    message m(500);
    msg_access::add_refs(m, 3);
    std::vector<message> copies;
    for (int i = 0; i < 3; ++i) copies.push_back(msg_access::shallow_copy(m));
    m = message();
    copies.pop_back();
    copies.pop_back();
    EXPECT_EQ(copies[0].size(), 500u);
}

TEST(Message, CrossThreadRelease) {
    static std::atomic<int> frees{0};
    frees = 0;
    for (int round = 0; round < 200; ++round) {
        message m(new char[64], 64, [](void* d, void*) {
            delete[] static_cast<char*>(d);
            frees.fetch_add(1);
        });
        std::vector<message> shares;
        for (int i = 0; i < 4; ++i) shares.push_back(m.share());
        std::vector<std::thread> threads;
        for (auto& s : shares) threads.emplace_back([x = std::move(s)]() mutable { x = message(); });
        m = message();
        for (auto& t : threads) t.join();
    }
    EXPECT_EQ(frees.load(), 200);
}

TEST(Message, StaticDataNotOwned) {
    static const char data[] = "constant payload that is longer than the inline capacity of a message!";
    message m = message::from_static(data, sizeof(data));
    EXPECT_EQ(m.data(), data);
    message s = m.share();
    EXPECT_EQ(s.data(), data);
}
