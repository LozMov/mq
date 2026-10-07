#include <gtest/gtest.h>

#include <netinet/in.h>

#include "mq/error.hpp"
#include "transport/address.hpp"

using namespace mq::detail;

TEST(Address, ParsesIpv4) {
    auto a = parse_tcp_endpoint("tcp://127.0.0.1:5555", false);
    ASSERT_TRUE(a);
    EXPECT_EQ(a->family(), AF_INET);
    EXPECT_EQ(format_tcp_endpoint(a->sa()), "tcp://127.0.0.1:5555");
}

TEST(Address, WildcardBind) {
    auto a = parse_tcp_endpoint("tcp://*:*", true);
    ASSERT_TRUE(a);
    EXPECT_EQ(format_tcp_endpoint(a->sa()), "tcp://0.0.0.0:0");
    EXPECT_FALSE(parse_tcp_endpoint("tcp://*:5555", false)); // can't connect to *
    EXPECT_FALSE(parse_tcp_endpoint("tcp://127.0.0.1:*", false));
}

TEST(Address, Ipv6Literal) {
    auto a = parse_tcp_endpoint("tcp://[::1]:7000", false);
    ASSERT_TRUE(a);
    EXPECT_EQ(a->family(), AF_INET6);
    EXPECT_EQ(format_tcp_endpoint(a->sa()), "tcp://[::1]:7000");
}

TEST(Address, Localhost) {
    auto a = parse_tcp_endpoint("tcp://localhost:1234", false);
    ASSERT_TRUE(a);
    EXPECT_EQ(a->family(), AF_INET);
}

TEST(Address, Invalid) {
    for (const char* ep : {"udp://1.2.3.4:5", "tcp://1.2.3.4", "tcp://:5", "tcp://1.2.3.4:abc",
                           "tcp://1.2.3.4:70000", "tcp://1.2.3.4:"}) {
        auto a = parse_tcp_endpoint(ep, true);
        ASSERT_FALSE(a) << ep;
        EXPECT_EQ(a.error(), mq::errc::invalid_endpoint) << ep;
    }
}
