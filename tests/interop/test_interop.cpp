// mq sockets talking to libzmq sockets over TCP.

#include <gtest/gtest.h>

#include <thread>
#include <zmq.hpp>
#include <zmq_addon.hpp>

#include "mq/mq.hpp"
#include "support/test_util.hpp"

using namespace mq;
using mq::test::bind_ephemeral;
using mq::test::recv_str;
using mq::test::set_timeouts;

namespace {
std::string zbind(zmq::socket_t& s) {
    s.set(zmq::sockopt::linger, 0);
    s.set(zmq::sockopt::rcvtimeo, 5000);
    s.bind("tcp://127.0.0.1:*");
    return s.get(zmq::sockopt::last_endpoint);
}
std::string zrecv(zmq::socket_t& s) {
    zmq::message_t m;
    if (!s.recv(m)) return "<timeout>";
    return m.to_string();
}

class Interop : public ::testing::TestWithParam<int> {}; // param: mq zmtp minor (1 or 0)
} // namespace

TEST_P(Interop, MqReqToZmqRep) {
    zmq::context_t zctx;
    zmq::socket_t rep(zctx, zmq::socket_type::rep);
    const auto ep = zbind(rep);
    context ctx;
    socket req(ctx, socket_type::req);
    set_timeouts(req);
    req.set(opt::zmtp_minor, GetParam());
    req.connect(ep);

    for (int i = 0; i < 100; ++i) {
        ASSERT_TRUE(req.send("req" + std::to_string(i)));
        ASSERT_EQ(zrecv(rep), "req" + std::to_string(i));
        rep.send(zmq::buffer("rep" + std::to_string(i)), zmq::send_flags::none);
        ASSERT_EQ(recv_str(req), "rep" + std::to_string(i));
    }
}

TEST_P(Interop, ZmqReqToMqRep) {
    context ctx;
    socket rep(ctx, socket_type::rep);
    set_timeouts(rep);
    rep.set(opt::zmtp_minor, GetParam());
    const auto ep = bind_ephemeral(rep);
    zmq::context_t zctx;
    zmq::socket_t req(zctx, zmq::socket_type::req);
    req.set(zmq::sockopt::linger, 0);
    req.set(zmq::sockopt::rcvtimeo, 5000);
    req.connect(ep);

    for (int i = 0; i < 100; ++i) {
        req.send(zmq::buffer("q" + std::to_string(i)), zmq::send_flags::none);
        ASSERT_EQ(recv_str(rep), "q" + std::to_string(i));
        ASSERT_TRUE(rep.send("a" + std::to_string(i)));
        ASSERT_EQ(zrecv(req), "a" + std::to_string(i));
    }
}

TEST_P(Interop, MultipartAndLargeReqRep) {
    zmq::context_t zctx;
    zmq::socket_t rep(zctx, zmq::socket_type::rep);
    const auto ep = zbind(rep);
    context ctx;
    socket req(ctx, socket_type::req);
    set_timeouts(req);
    req.set(opt::zmtp_minor, GetParam());
    req.connect(ep);

    std::vector<message> parts;
    parts.emplace_back(std::string_view("head"));
    parts.emplace_back(std::string(1 << 20, 'L'));
    ASSERT_TRUE(req.send_multipart(parts));

    std::vector<zmq::message_t> got;
    ASSERT_TRUE(zmq::recv_multipart(rep, std::back_inserter(got)));
    ASSERT_EQ(got.size(), 2u);
    EXPECT_EQ(got[0].to_string(), "head");
    EXPECT_EQ(got[1].size(), std::size_t{1} << 20);
    zmq::send_multipart(rep, got);

    auto back = req.recv_multipart();
    ASSERT_TRUE(back);
    ASSERT_EQ(back->size(), 2u);
    EXPECT_EQ((*back)[1].size(), std::size_t{1} << 20);
}

TEST_P(Interop, ZmqPubToMqSub) {
    zmq::context_t zctx;
    zmq::socket_t pub(zctx, zmq::socket_type::pub);
    const auto ep = zbind(pub);
    context ctx;
    socket sub(ctx, socket_type::sub);
    set_timeouts(sub, 50);
    sub.set(opt::zmtp_minor, GetParam());
    sub.set(opt::subscribe, "news");
    sub.connect(ep);

    std::string got;
    for (int i = 0; i < 200 && got.empty(); ++i) {
        pub.send(zmq::str_buffer("weather-no"), zmq::send_flags::none);
        pub.send(zmq::str_buffer("news-yes"), zmq::send_flags::sndmore);
        pub.send(zmq::str_buffer("body"), zmq::send_flags::none);
        if (auto m = sub.recv()) {
            got = m->to_string();
            ASSERT_TRUE(m->more());
            EXPECT_EQ(recv_str(sub), "body");
        }
    }
    EXPECT_EQ(got, "news-yes");
}

TEST_P(Interop, MqPubToZmqSub) {
    context ctx;
    socket pub(ctx, socket_type::pub);
    set_timeouts(pub);
    pub.set(opt::zmtp_minor, GetParam());
    const auto ep = bind_ephemeral(pub);
    zmq::context_t zctx;
    zmq::socket_t sub(zctx, zmq::socket_type::sub);
    sub.set(zmq::sockopt::linger, 0);
    sub.set(zmq::sockopt::rcvtimeo, 50);
    sub.set(zmq::sockopt::subscribe, "keep");
    sub.connect(ep);

    std::string got;
    for (int i = 0; i < 200 && got.empty(); ++i) {
        ASSERT_TRUE(pub.send("drop-me"));
        ASSERT_TRUE(pub.send("keep-me"));
        zmq::message_t m;
        if (sub.recv(m)) got = m.to_string();
    }
    EXPECT_EQ(got, "keep-me");
    // Nothing that was filtered at the publisher should arrive.
    zmq::message_t m;
    while (sub.recv(m, zmq::recv_flags::dontwait)) EXPECT_EQ(m.to_string(), "keep-me");
}

TEST_P(Interop, ZmqXpubSeesMqSubscriptions) {
    // libzmq XPUB is the oracle: it surfaces exactly what our SUB sent.
    zmq::context_t zctx;
    zmq::socket_t xpub(zctx, zmq::socket_type::xpub);
    xpub.set(zmq::sockopt::xpub_verbose, 1);
    xpub.set(zmq::sockopt::xpub_verboser, 1);
    const auto ep = zbind(xpub);
    context ctx;
    socket sub(ctx, socket_type::sub);
    set_timeouts(sub);
    sub.set(opt::zmtp_minor, GetParam());
    sub.set(opt::subscribe, "alpha");
    sub.connect(ep);

    EXPECT_EQ(zrecv(xpub), std::string("\x01" "alpha"));
    sub.set(opt::subscribe, "beta");
    EXPECT_EQ(zrecv(xpub), std::string("\x01" "beta"));
    sub.set(opt::unsubscribe, "alpha");
    EXPECT_EQ(zrecv(xpub), std::string("\x00" "alpha", 6));
}

TEST_P(Interop, ZmqXsubSubscribesToMqPub) {
    context ctx;
    socket pub(ctx, socket_type::pub);
    set_timeouts(pub);
    pub.set(opt::zmtp_minor, GetParam());
    const auto ep = bind_ephemeral(pub);
    zmq::context_t zctx;
    zmq::socket_t xsub(zctx, zmq::socket_type::xsub);
    xsub.set(zmq::sockopt::linger, 0);
    xsub.set(zmq::sockopt::rcvtimeo, 50);
    xsub.connect(ep);
    xsub.send(zmq::str_buffer("\x01" "t"), zmq::send_flags::none);

    std::string got;
    for (int i = 0; i < 200 && got.empty(); ++i) {
        ASSERT_TRUE(pub.send("u-no"));
        ASSERT_TRUE(pub.send("t-yes"));
        zmq::message_t m;
        if (xsub.recv(m)) got = m.to_string();
    }
    EXPECT_EQ(got, "t-yes");
}

TEST(InteropMisc, LargeVolumeZmqPubToMqSub) {
    zmq::context_t zctx;
    zmq::socket_t pub(zctx, zmq::socket_type::pub);
    pub.set(zmq::sockopt::sndhwm, 0);
    const auto ep = zbind(pub);
    context ctx;
    socket sub(ctx, socket_type::sub);
    set_timeouts(sub);
    sub.set(opt::rcvhwm, 0);
    sub.set(opt::subscribe, "");
    sub.connect(ep);

    // Sync first.
    sub.set(opt::rcvtimeo, 10);
    bool synced = false;
    for (int i = 0; i < 500 && !synced; ++i) {
        pub.send(zmq::str_buffer("sync"), zmq::send_flags::none);
        synced = sub.recv().has_value();
    }
    ASSERT_TRUE(synced);
    while (sub.recv(recv_flags::dontwait)) {
    }
    sub.set(opt::rcvtimeo, 5000);

    constexpr int n = 100'000;
    std::thread producer([&] {
        for (int i = 0; i < n; ++i) {
            zmq::message_t m(static_cast<std::size_t>(16 + i % 3000));
            std::memcpy(m.data(), &i, sizeof(i));
            pub.send(m, zmq::send_flags::none);
        }
    });
    for (int i = 0; i < n; ++i) {
        auto m = sub.recv();
        ASSERT_TRUE(m) << i;
        ASSERT_EQ(m->size(), static_cast<std::size_t>(16 + i % 3000));
        int v;
        std::memcpy(&v, m->data(), sizeof(v));
        ASSERT_EQ(v, i);
    }
    producer.join();
}

INSTANTIATE_TEST_SUITE_P(Zmtp, Interop, ::testing::Values(1, 0),
                         [](const auto& param_info) { return param_info.param ? "zmtp31" : "zmtp30"; });
