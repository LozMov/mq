#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <vector>

#include "core/mailbox.hpp"
#include "core/pipe.hpp"

using namespace mq::detail;

TEST(Mailbox, EmptyRecvDoesNotBlock) {
    auto mb = make_intrusive<Mailbox>();
    Command c;
    EXPECT_FALSE(mb->recv(c, 0));
}

TEST(Mailbox, RecvTimeout) {
    auto mb = make_intrusive<Mailbox>();
    Command c;
    const auto t0 = std::chrono::steady_clock::now();
    EXPECT_FALSE(mb->recv(c, 50));
    EXPECT_GE(std::chrono::steady_clock::now() - t0, std::chrono::milliseconds(45));
}

TEST(Mailbox, SendThenRecv) {
    auto mb = make_intrusive<Mailbox>();
    int hits = 0;
    mb->send(Command{Command::Type::call, {}, [&] { ++hits; }});
    Command c;
    ASSERT_TRUE(mb->recv(c, 0));
    c.fn();
    EXPECT_EQ(hits, 1);
    EXPECT_FALSE(mb->recv(c, 0));
}

TEST(Mailbox, ClosedMailboxRejects) {
    auto mb = make_intrusive<Mailbox>();
    mb->close();
    EXPECT_FALSE(mb->send(Command{Command::Type::stop, {}, {}}));
}

TEST(Mailbox, MultiProducerStress) {
    auto mb = make_intrusive<Mailbox>();
    constexpr int producers = 4;
    constexpr int per_producer = 100'000;
    std::atomic<long> sum{0};
    std::vector<std::thread> threads;
    for (int p = 0; p < producers; ++p)
        threads.emplace_back([&, p] {
            for (int i = 0; i < per_producer; ++i)
                mb->send(Command{Command::Type::call, {}, [&sum, v = p * per_producer + i] { sum += v; }});
        });
    int received = 0;
    Command c;
    while (received < producers * per_producer) {
        ASSERT_TRUE(mb->recv(c, 5000)) << "lost wakeup after " << received;
        c.fn();
        ++received;
    }
    for (auto& t : threads) t.join();
    const long n = producers * per_producer;
    EXPECT_EQ(sum.load(), n * (n - 1) / 2);
}

TEST(Mailbox, SignalOnlyOnSleepTransition) {
    auto mb = make_intrusive<Mailbox>();
    // Reader asleep: first send signals the eventfd; subsequent ones do not
    // need to (but recv must still see all of them).
    for (int i = 0; i < 10; ++i) mb->send(Command{Command::Type::stop, {}, {}});
    Command c;
    int n = 0;
    while (mb->recv(c, 0)) ++n;
    EXPECT_EQ(n, 10);
}
