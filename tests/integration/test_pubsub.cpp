#include <gtest/gtest.h>

#include <string>
#include <thread>
#include <vector>

#include "mq/mq.hpp"
#include "support/test_util.hpp"

using namespace mq;
using mq::test::bind_ephemeral;
using mq::test::recv_str;
using mq::test::set_timeouts;

namespace {
/// Publish `probe` until `sub` receives it (subscriptions propagate asynchronously).
void sync_pubsub(socket& pub, socket& sub, const std::string& probe = "sync") {
    sub.set(opt::rcvtimeo, 10);
    for (int i = 0; i < 500; ++i) {
        ASSERT_TRUE(pub.send(probe));
        auto r = sub.recv();
        if (r && r->to_string() == probe) {
            // Drain duplicates of the probe.
            while (auto d = sub.recv(recv_flags::dontwait)) {
            }
            sub.set(opt::rcvtimeo, 5000);
            return;
        }
    }
    FAIL() << "subscription never became active";
}
} // namespace

TEST(PubSub, SubscribeAllReceives) {
    context ctx;
    socket pub(ctx, socket_type::pub);
    socket sub(ctx, socket_type::sub);
    set_timeouts(pub);
    set_timeouts(sub);
    sub.set(opt::subscribe, "");
    sub.connect(bind_ephemeral(pub));
    sync_pubsub(pub, sub);
    for (int i = 0; i < 1000; ++i) ASSERT_TRUE(pub.send(std::to_string(i)));
    for (int i = 0; i < 1000; ++i) ASSERT_EQ(recv_str(sub), std::to_string(i));
}

TEST(PubSub, PrefixFiltering) {
    context ctx;
    socket pub(ctx, socket_type::pub);
    socket sub(ctx, socket_type::sub);
    set_timeouts(pub);
    set_timeouts(sub);
    sub.set(opt::subscribe, "A");
    sub.set(opt::subscribe, "sync");
    sub.connect(bind_ephemeral(pub));
    sync_pubsub(pub, sub);

    for (auto t : {"A1", "B1", "AB", "C", "A"}) ASSERT_TRUE(pub.send(t));
    ASSERT_TRUE(pub.send("sync-end"));
    std::vector<std::string> got;
    for (;;) {
        auto s = recv_str(sub);
        if (s == "sync-end") break;
        got.push_back(s);
    }
    EXPECT_EQ(got, (std::vector<std::string>{"A1", "AB", "A"}));
}

TEST(PubSub, UnsubscribeIsRefcounted) {
    context ctx;
    socket pub(ctx, socket_type::pub);
    socket sub(ctx, socket_type::sub);
    set_timeouts(pub);
    set_timeouts(sub);
    sub.set(opt::subscribe, "x");
    sub.set(opt::subscribe, "x");
    sub.set(opt::subscribe, "sync");
    sub.connect(bind_ephemeral(pub));
    sync_pubsub(pub, sub);

    sub.set(opt::unsubscribe, "x"); // still one reference left
    ASSERT_TRUE(pub.send("x1"));
    EXPECT_EQ(recv_str(sub), "x1");

    sub.set(opt::unsubscribe, "x"); // gone now
    // The cancel travels asynchronously; the SUB-side filter drops it anyway.
    ASSERT_TRUE(pub.send("x2"));
    ASSERT_TRUE(pub.send("sync-end"));
    EXPECT_EQ(recv_str(sub), "sync-end");
}

TEST(PubSub, MultipartDeliveredAtomicallyAndFilteredByFirstFrame) {
    context ctx;
    socket pub(ctx, socket_type::pub);
    socket sub(ctx, socket_type::sub);
    set_timeouts(pub);
    set_timeouts(sub);
    sub.set(opt::subscribe, "keep");
    sub.set(opt::subscribe, "sync");
    sub.connect(bind_ephemeral(pub));
    sync_pubsub(pub, sub);

    std::vector<message> drop;
    drop.emplace_back(std::string_view("drop"));
    drop.emplace_back(std::string_view("keep-but-not-first"));
    ASSERT_TRUE(pub.send_multipart(drop));
    std::vector<message> keep;
    keep.emplace_back(std::string_view("keep"));
    keep.emplace_back(std::string(10'000, 'k'));
    ASSERT_TRUE(pub.send_multipart(keep));

    auto got = sub.recv_multipart();
    ASSERT_TRUE(got);
    ASSERT_EQ(got->size(), 2u);
    EXPECT_EQ((*got)[0].to_string(), "keep");
    EXPECT_EQ((*got)[1].size(), 10'000u);
}

TEST(PubSub, FanOutToManySubscribers) {
    context ctx(2);
    socket pub(ctx, socket_type::pub);
    set_timeouts(pub);
    const auto ep = bind_ephemeral(pub);
    constexpr int nsub = 8;
    std::vector<socket> subs;
    for (int i = 0; i < nsub; ++i) {
        subs.emplace_back(ctx, socket_type::sub);
        set_timeouts(subs.back());
        subs.back().set(opt::subscribe, "");
        subs.back().connect(ep);
    }
    for (auto& s : subs) sync_pubsub(pub, s);
    message big(5000); // heap body shared by all subscribers
    std::memset(big.data(), 'z', 5000);
    ASSERT_TRUE(pub.send(big));
    ASSERT_TRUE(pub.send("small"));
    for (auto& s : subs) {
        auto m = s.recv();
        ASSERT_TRUE(m);
        while (m->to_string() == "sync") m = s.recv(); // probes sent for later subscribers
        EXPECT_EQ(m->size(), 5000u);
        EXPECT_EQ(recv_str(s), "small");
    }
}

TEST(PubSub, SubConnectsBeforePubBinds) {
    context ctx;
    // Reserve a port, then release it so the PUB can bind it later.
    std::string ep;
    {
        socket tmp(ctx, socket_type::pub);
        tmp.set(opt::linger, 0);
        ep = bind_ephemeral(tmp);
    }
    socket sub(ctx, socket_type::sub);
    set_timeouts(sub);
    sub.set(opt::reconnect_ivl, 20);
    sub.set(opt::subscribe, "");
    sub.connect(ep);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    socket pub(ctx, socket_type::pub);
    set_timeouts(pub);
    pub.bind(ep);
    sync_pubsub(pub, sub);
    ASSERT_TRUE(pub.send("hello"));
    EXPECT_EQ(recv_str(sub), "hello");
}

TEST(PubSub, ResubscribesAfterPublisherRestart) {
    context ctx;
    socket sub(ctx, socket_type::sub);
    set_timeouts(sub);
    sub.set(opt::reconnect_ivl, 20);
    sub.set(opt::subscribe, "t");
    sub.set(opt::subscribe, "sync");

    std::string ep;
    {
        socket pub(ctx, socket_type::pub);
        set_timeouts(pub);
        ep = bind_ephemeral(pub);
        sub.connect(ep);
        sync_pubsub(pub, sub);
        ASSERT_TRUE(pub.send("t1"));
        EXPECT_EQ(recv_str(sub), "t1");
    }
    socket pub2(ctx, socket_type::pub);
    set_timeouts(pub2);
    // close() releases the listening port asynchronously on the I/O thread.
    ASSERT_TRUE(mq::test::eventually([&] {
        try {
            pub2.bind(ep);
            return true;
        } catch (const mq::error&) {
            return false;
        }
    }));
    sync_pubsub(pub2, sub);
    ASSERT_TRUE(pub2.send("u-dropped"));
    ASSERT_TRUE(pub2.send("t2"));
    EXPECT_EQ(recv_str(sub), "t2");
}

TEST(PubSub, PubDropsAtHwmWhenSubscriberStalls) {
    context ctx;
    socket pub(ctx, socket_type::pub);
    socket sub(ctx, socket_type::sub);
    set_timeouts(pub);
    set_timeouts(sub);
    pub.set(opt::sndhwm, 10);
    sub.set(opt::rcvhwm, 10);
    sub.set(opt::subscribe, "");
    sub.connect(bind_ephemeral(pub));
    sync_pubsub(pub, sub);

    constexpr int sent = 200'000;
    message payload(1000);
    for (int i = 0; i < sent; ++i) ASSERT_TRUE(pub.send(payload.copy())); // never blocks
    ASSERT_TRUE(pub.send("end"));

    int received = 0;
    sub.set(opt::rcvtimeo, 500);
    while (auto m = sub.recv()) {
        if (m->size() == 3) break;
        ++received;
    }
    EXPECT_GT(received, 0);
    EXPECT_LT(received, sent); // TCP buffers absorb some, but not 200 MB
}

TEST(PubSub, LosslessWithUnlimitedHwm) {
    context ctx;
    socket pub(ctx, socket_type::pub);
    socket sub(ctx, socket_type::sub);
    set_timeouts(pub);
    set_timeouts(sub);
    pub.set(opt::sndhwm, 0);
    sub.set(opt::rcvhwm, 0);
    sub.set(opt::subscribe, "");
    sub.connect(bind_ephemeral(pub));
    sync_pubsub(pub, sub);

    constexpr int n = 200'000;
    std::thread producer([&] {
        for (int i = 0; i < n; ++i) {
            message m(sizeof(int));
            std::memcpy(m.data(), &i, sizeof(i));
            ASSERT_TRUE(pub.send(m));
        }
    });
    for (int i = 0; i < n; ++i) {
        auto m = sub.recv();
        ASSERT_TRUE(m);
        int v;
        std::memcpy(&v, m->data(), sizeof(v));
        ASSERT_EQ(v, i);
    }
    producer.join();
}

TEST(PubSub, RecvOnPubAndSendOnSubNotSupported) {
    context ctx;
    socket pub(ctx, socket_type::pub);
    socket sub(ctx, socket_type::sub);
    EXPECT_EQ(pub.recv(recv_flags::dontwait).error(), errc::not_supported);
    EXPECT_EQ(sub.send("x").error(), errc::not_supported);
}
