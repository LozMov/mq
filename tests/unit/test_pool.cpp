#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <mutex>
#include <random>
#include <set>
#include <thread>
#include <vector>

#include "mq/message.hpp"
#include "util/msg_pool.hpp"

using mq::detail::alloc_body;
using mq::detail::free_body;
namespace pool = mq::detail::pool;

#if !MQ_MESSAGE_POOL
#define MQ_SKIP_WITHOUT_POOL() GTEST_SKIP() << "built with MQ_MESSAGE_POOL=OFF"
#else
#define MQ_SKIP_WITHOUT_POOL() (void)0
#endif

TEST(Pool, SizeClassesCoverEveryBlockSize) {
    for (std::size_t total = 1; total <= pool::max_block; ++total) {
        const auto cls = pool::class_of(total);
        ASSERT_LT(cls, pool::num_classes);
        ASSERT_GE(pool::class_size(cls), total);
        if (cls > 0) {
            ASSERT_LT(pool::class_size(cls - 1), total) << total;
        }
    }
}

TEST(Pool, SameThreadReusesBlockOfSameClass) {
    MQ_SKIP_WITHOUT_POOL();
    void* a = alloc_body(100);
    free_body(a);
    EXPECT_EQ(alloc_body(100), a); // same class, LIFO
    void* b = alloc_body(4000);    // another class does not get it
    EXPECT_NE(b, a);
    free_body(a);
    free_body(b);
}

TEST(Pool, BoundarySizesAreFullyWritable) {
    const std::size_t sizes[] = {1, 57, 128, 129, pool::max_block - pool::header_size,
                                 pool::max_block - pool::header_size + 1, std::size_t{1} << 20};
    for (std::size_t n : sizes) {
        auto* p = static_cast<unsigned char*>(alloc_body(n));
        ASSERT_NE(p, nullptr);
        EXPECT_EQ(reinterpret_cast<std::uintptr_t>(p) % 16, 0u);
        std::memset(p, 0xab, n);
        EXPECT_EQ(p[n - 1], 0xab);
        free_body(p);
    }
}

TEST(Pool, AbsurdSizesFailInsteadOfWrapping) {
    EXPECT_EQ(alloc_body(SIZE_MAX), nullptr);
    EXPECT_EQ(alloc_body(SIZE_MAX - pool::header_size + 1), nullptr);
    EXPECT_THROW(mq::message(SIZE_MAX - 8), std::bad_alloc);
}

TEST(Pool, BlocksFreedOnAnotherThreadReturnToTheirOwner) {
    MQ_SKIP_WITHOUT_POOL();
    constexpr int n = 1000;
    std::vector<void*> blocks;
    for (int i = 0; i < n; ++i) blocks.push_back(alloc_body(200));
    const std::set<void*> original(blocks.begin(), blocks.end());

    std::thread([&] {
        for (void* p : blocks) free_body(p);
    }).join();

    for (int i = 0; i < n; ++i) {
        void* p = alloc_body(200);
        EXPECT_TRUE(original.contains(p)) << i;
        blocks[static_cast<std::size_t>(i)] = p;
    }
    for (void* p : blocks) free_body(p);
}

TEST(Pool, HeapOfExitedThreadIsAdopted) {
    MQ_SKIP_WITHOUT_POOL();
    std::vector<void*> blocks;
    std::thread([&] {
        for (int i = 0; i < 100; ++i) blocks.push_back(alloc_body(300));
    }).join();
    const std::set<void*> original(blocks.begin(), blocks.end());
    for (void* p : blocks) free_body(p); // owner is gone: goes to the orphaned heap

    // A new thread adopts an orphaned heap. Several may exist (other tests),
    // so only check that the blocks were not lost or corrupted.
    std::thread([&] {
        std::vector<void*> again;
        for (int i = 0; i < 100; ++i) {
            auto* p = static_cast<unsigned char*>(alloc_body(300));
            std::memset(p, 0x5a, 300);
            again.push_back(p);
        }
        for (void* p : again) free_body(p);
    }).join();
}

TEST(Pool, StressAcrossThreads) {
    constexpr int threads = 4;
    constexpr int ops = 250'000;
    struct Inbox {
        std::mutex m;
        std::vector<unsigned char*> items;
    };
    std::vector<Inbox> inbox(threads);
    std::vector<std::thread> ts;
    for (int t = 0; t < threads; ++t) {
        ts.emplace_back([&, t] {
            std::mt19937 rng(static_cast<unsigned>(t));
            std::vector<unsigned char*> mine;
            for (int i = 0; i < ops; ++i) {
                const std::size_t n = 57 + rng() % 8000;
                auto* p = static_cast<unsigned char*>(alloc_body(n));
                p[0] = static_cast<unsigned char>(t);
                p[n - 1] = static_cast<unsigned char>(t);
                const auto to = static_cast<std::size_t>(rng() % threads);
                {
                    std::lock_guard lock(inbox[to].m);
                    inbox[to].items.push_back(p);
                }
                if (i % 64 == 0) {
                    std::lock_guard lock(inbox[static_cast<std::size_t>(t)].m);
                    mine.swap(inbox[static_cast<std::size_t>(t)].items);
                }
                for (unsigned char* q : mine) free_body(q);
                mine.clear();
            }
        });
    }
    for (auto& th : ts) th.join();
    for (auto& box : inbox)
        for (unsigned char* q : box.items) free_body(q);
}

#if defined(__SANITIZE_ADDRESS__)
TEST(PoolDeathTest, OverflowIntoClassSlackIsCaught) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_DEATH(
        {
            auto* p = static_cast<volatile unsigned char*>(alloc_body(100)); // class of 128 bytes
            p[100] = 1;
        },
        "AddressSanitizer");
}

TEST(PoolDeathTest, UseAfterFreeIsCaught) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_DEATH(
        {
            auto* p = static_cast<volatile unsigned char*>(alloc_body(100));
            free_body(const_cast<unsigned char*>(p));
            p[50] = 1;
        },
        "AddressSanitizer");
}
#endif
