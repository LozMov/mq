// Byte-level checks of our ZMTP implementation against a live libzmq.

#include <gtest/gtest.h>

#include <netinet/in.h>
#include <sys/socket.h>
#include <thread>
#include <zmq.hpp>

#include "interop/raw_tcp.hpp"
#include "mq/mq.hpp"
#include "support/test_util.hpp"

using namespace mq;
using mq::detail::msg_access;
namespace zmtp = mq::detail::zmtp;

namespace {
std::string zmq_bind(zmq::socket_t& s) {
    s.set(zmq::sockopt::linger, 0);
    s.bind("tcp://127.0.0.1:*");
    return s.get(zmq::sockopt::last_endpoint);
}

zmtp::Properties expect_ready(test::RawZmtp& raw) {
    message f = raw.recv_frame();
    EXPECT_TRUE(msg_access::is_command(f));
    auto cmd = zmtp::parse_command({static_cast<const unsigned char*>(f.data()), f.size()});
    EXPECT_TRUE(cmd);
    EXPECT_EQ(cmd->name, "READY");
    auto props = zmtp::parse_properties(cmd->data);
    EXPECT_TRUE(props) << props.error();
    return *props;
}
} // namespace

TEST(WireGolden, LibzmqGreetingAndReadyParse) {
    zmq::context_t zctx;
    zmq::socket_t rep(zctx, zmq::socket_type::rep);
    test::RawZmtp raw(zmq_bind(rep));
    auto g = raw.handshake_greeting();
    EXPECT_EQ(g.major, 3);
    EXPECT_GE(g.minor, 0);
    EXPECT_EQ(g.mechanism, "NULL");
    RecordProperty("libzmq_zmtp_minor", g.minor);

    raw.send_command(zmtp::make_ready(socket_type::req));
    auto props = expect_ready(raw);
    EXPECT_EQ(zmtp::find_property(props, "Socket-Type"), "REP");
}

TEST(WireGolden, RawReqTalksToLibzmqRep) {
    zmq::context_t zctx;
    zmq::socket_t rep(zctx, zmq::socket_type::rep);
    rep.set(zmq::sockopt::rcvtimeo, 3000);
    test::RawZmtp raw(zmq_bind(rep));
    raw.handshake_greeting();
    raw.send_command(zmtp::make_ready(socket_type::req));
    expect_ready(raw);

    raw.send_frame(zmtp::flag_more, ""); // REQ delimiter
    raw.send_frame(0, "hello");
    zmq::message_t m;
    ASSERT_TRUE(rep.recv(m));
    EXPECT_EQ(m.to_string(), "hello");
    rep.send(zmq::str_buffer("world"), zmq::send_flags::none);

    message d = raw.recv_frame();
    EXPECT_TRUE(d.empty());
    EXPECT_TRUE(d.more());
    message body = raw.recv_frame();
    EXPECT_EQ(body.to_string(), "world");
    EXPECT_FALSE(body.more());
}

TEST(WireGolden, BytewiseGreetingAccepted) {
    zmq::context_t zctx;
    zmq::socket_t rep(zctx, zmq::socket_type::rep);
    test::RawZmtp raw(zmq_bind(rep));
    auto g = raw.handshake_greeting(1, /*bytewise=*/true);
    EXPECT_EQ(g.major, 3);
}

TEST(WireGolden, SubscribeCommandToLibzmqPub) {
    zmq::context_t zctx;
    zmq::socket_t pub(zctx, zmq::socket_type::pub);
    test::RawZmtp raw(zmq_bind(pub));
    auto g = raw.handshake_greeting(1);
    raw.send_command(zmtp::make_ready(socket_type::sub));
    expect_ready(raw);
    if (g.minor >= 1) {
        std::vector<unsigned char> sub;
        zmtp::append_command_name(sub, "SUBSCRIBE");
        sub.push_back('a');
        raw.send_command(sub);
    } else {
        raw.send_frame(0, "\x01" "a");
    }
    // Keep publishing until the subscription has been processed.
    std::thread publisher([&] {
        for (int i = 0; i < 200; ++i) {
            pub.send(zmq::str_buffer("b-filtered"), zmq::send_flags::none);
            pub.send(zmq::str_buffer("a-match"), zmq::send_flags::none);
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });
    message f = raw.recv_frame();
    EXPECT_EQ(f.to_string(), "a-match");
    publisher.join();
}

TEST(WireGolden, LegacySubscriptionFrameToLibzmqPub) {
    zmq::context_t zctx;
    zmq::socket_t pub(zctx, zmq::socket_type::pub);
    test::RawZmtp raw(zmq_bind(pub));
    raw.handshake_greeting(0); // announce ZMTP 3.0
    raw.send_command(zmtp::make_ready(socket_type::sub));
    expect_ready(raw);
    raw.send_frame(0, "\x01" "x");
    std::thread publisher([&] {
        for (int i = 0; i < 200; ++i) {
            pub.send(zmq::str_buffer("y-no"), zmq::send_flags::none);
            pub.send(zmq::str_buffer("x-yes"), zmq::send_flags::none);
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });
    EXPECT_EQ(raw.recv_frame().to_string(), "x-yes");
    publisher.join();
}

TEST(WireGolden, MqEngineAcceptsLibzmqReq) {
    // A libzmq REQ connects to an mq REP: covers libzmq's greeting style
    // (fragmented writes, non-zero padding) hitting our parser.
    mq::context ctx;
    mq::socket rep(ctx, socket_type::rep);
    test::set_timeouts(rep);
    const auto ep = test::bind_ephemeral(rep);
    zmq::context_t zctx;
    zmq::socket_t req(zctx, zmq::socket_type::req);
    req.set(zmq::sockopt::linger, 0);
    req.set(zmq::sockopt::rcvtimeo, 3000);
    req.connect(ep);
    req.send(zmq::str_buffer("from-zmq"), zmq::send_flags::none);
    EXPECT_EQ(test::recv_str(rep), "from-zmq");
    ASSERT_TRUE(rep.send("from-mq"));
    zmq::message_t m;
    ASSERT_TRUE(req.recv(m));
    EXPECT_EQ(m.to_string(), "from-mq");
}

TEST(WireGolden, MqSendsExpectedBytes) {
    // An mq REQ connects to a raw server: check the exact greeting and READY.
    int lfd = ::socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ASSERT_EQ(::bind(lfd, reinterpret_cast<sockaddr*>(&a), sizeof(a)), 0);
    ::listen(lfd, 1);
    socklen_t len = sizeof(a);
    ::getsockname(lfd, reinterpret_cast<sockaddr*>(&a), &len);

    mq::context ctx;
    mq::socket req(ctx, socket_type::req);
    req.set(opt::linger, 0);
    req.connect("tcp://127.0.0.1:" + std::to_string(ntohs(a.sin_port)));
    const int cfd = ::accept(lfd, nullptr, nullptr);
    ::close(lfd);
    test::RawZmtp raw(cfd);
    auto g = raw.handshake_greeting(1);
    EXPECT_EQ(g.minor, 1);
    EXPECT_EQ(raw.peer_greeting[0], 0xFF);
    EXPECT_EQ(raw.peer_greeting[9], 0x7F);
    EXPECT_EQ(raw.peer_greeting[32], 0x00); // as-server

    raw.send_command(zmtp::make_ready(socket_type::rep));
    auto props = expect_ready(raw);
    EXPECT_EQ(zmtp::find_property(props, "Socket-Type"), "REQ");
    EXPECT_EQ(zmtp::find_property(props, "Identity"), "");

    ASSERT_TRUE(req.send("q"));
    message d = raw.recv_frame();
    EXPECT_TRUE(d.empty() && d.more());
    EXPECT_EQ(raw.recv_frame().to_string(), "q");
}
