#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <thread>

#include "core/pipe.hpp"
#include "util/ypipe.hpp"

using mq::detail::ypipe;

namespace {
#if defined(__SANITIZE_THREAD__) || defined(__SANITIZE_ADDRESS__)
constexpr std::uint64_t stress_items = 2'000'000;
#else
constexpr std::uint64_t stress_items = 50'000'000;
#endif
} // namespace

TEST(YPipe, IncompleteWritesInvisibleUntilComplete) {
    ypipe<int, 4> p;
    int v = 0;
    EXPECT_FALSE(p.read(v)); // reader asleep now
    p.write(1, true);
    p.write(2, true);
    EXPECT_TRUE(p.flush()); // nothing complete yet -> nothing published
    EXPECT_FALSE(p.read(v));
    p.write(3, false);
    EXPECT_FALSE(p.flush()); // reader was asleep: must be signalled
    ASSERT_TRUE(p.read(v));
    EXPECT_EQ(v, 1);
    ASSERT_TRUE(p.read(v));
    EXPECT_EQ(v, 2);
    ASSERT_TRUE(p.read(v));
    EXPECT_EQ(v, 3);
    EXPECT_FALSE(p.read(v));
}

TEST(YPipe, UnwriteRollsBackIncomplete) {
    ypipe<std::unique_ptr<int>, 4> p;
    p.write(std::make_unique<int>(1), false);
    p.write(std::make_unique<int>(2), true);
    p.write(std::make_unique<int>(3), true);
    std::unique_ptr<int> out;
    ASSERT_TRUE(p.unwrite(out));
    EXPECT_EQ(*out, 3);
    ASSERT_TRUE(p.unwrite(out));
    EXPECT_EQ(*out, 2);
    EXPECT_FALSE(p.unwrite(out)); // 1 is complete
    p.flush();
    ASSERT_TRUE(p.read(out));
    EXPECT_EQ(*out, 1);
}

TEST(YPipe, FlushReportsSleepOncePerTransition) {
    ypipe<int, 8> p;
    int v;
    EXPECT_FALSE(p.check_read()); // asleep
    p.write(1, false);
    EXPECT_FALSE(p.flush()); // wake needed
    p.write(2, false);
    EXPECT_TRUE(p.flush()); // reader awake (has not drained yet)
    EXPECT_TRUE(p.read(v));
    EXPECT_TRUE(p.read(v));
    EXPECT_FALSE(p.read(v)); // asleep again
    p.write(3, false);
    EXPECT_FALSE(p.flush());
}

TEST(YPipe, ChunkBoundariesAndDestructionOfPending) {
    // Many items across chunk boundaries; leave some unread for the destructor.
    auto p = std::make_unique<ypipe<std::unique_ptr<int>, 4>>();
    for (int i = 0; i < 1000; ++i) p->write(std::make_unique<int>(i), false);
    p->flush();
    std::unique_ptr<int> out;
    for (int i = 0; i < 500; ++i) {
        ASSERT_TRUE(p->read(out));
        ASSERT_EQ(*out, i);
    }
    p.reset(); // must free the remaining 500 (checked by ASan builds)
}

TEST(YPipe, TwoThreadStress) {
    ypipe<std::uint64_t, 256> p;
    std::atomic<bool> asleep_signal{false};
    std::atomic<std::uint64_t> wakes{0};

    std::thread writer([&] {
        for (std::uint64_t i = 0; i < stress_items; ++i) {
            p.write(std::uint64_t{i}, false);
            if ((i & 31) == 31 || i + 1 == stress_items) {
                if (!p.flush()) {
                    wakes.fetch_add(1, std::memory_order_relaxed);
                    asleep_signal.store(true, std::memory_order_release);
                }
            }
        }
    });

    std::uint64_t expected = 0;
    std::uint64_t v;
    while (expected < stress_items) {
        if (p.read(v)) {
            ASSERT_EQ(v, expected);
            ++expected;
        } else {
            // Reader is asleep; wait for the writer's wake-up.
            while (!asleep_signal.exchange(false, std::memory_order_acquire)) std::this_thread::yield();
        }
    }
    writer.join();
    EXPECT_FALSE(p.read(v));
}

TEST(PipeDir, HwmBlocksAndWakesWriter) {
    mq::detail::PipeDir d(10); // lwm batch = 5
    for (int i = 0; i < 10; ++i) {
        ASSERT_TRUE(d.check_write(true));
        d.write(mq::message(std::string_view("x")));
    }
    d.flush();
    EXPECT_FALSE(d.check_write(true)); // full: writer now waiting

    mq::message m;
    bool wake = false;
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(d.read(m, wake));
        EXPECT_FALSE(wake);
    }
    ASSERT_TRUE(d.read(m, wake)); // 5th read publishes and finds the waiting writer
    EXPECT_TRUE(wake);
    EXPECT_TRUE(d.check_write(true));
}

TEST(PipeDir, MultipartCountsAsOneMessage) {
    mq::detail::PipeDir d(1);
    ASSERT_TRUE(d.check_write(true));
    mq::message a(std::string_view("a"));
    a.set_more(true);
    d.write(std::move(a));
    d.write(mq::message(std::string_view("b")));
    d.flush();
    EXPECT_FALSE(d.check_write(false));
    mq::message m;
    bool wake = false;
    ASSERT_TRUE(d.read(m, wake));
    EXPECT_TRUE(m.more());
    ASSERT_TRUE(d.read(m, wake));
    EXPECT_FALSE(m.more());
    EXPECT_TRUE(d.check_write(false));
}
