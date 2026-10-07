#include <gtest/gtest.h>

#include <zmq.hpp>

// Proves the libzmq toolchain (Conan cppzmq) links and works.
TEST(ZmqSmoke, InprocReqRep) {
    zmq::context_t ctx;
    zmq::socket_t rep(ctx, zmq::socket_type::rep);
    zmq::socket_t req(ctx, zmq::socket_type::req);
    rep.bind("inproc://smoke");
    req.connect("inproc://smoke");
    req.send(zmq::str_buffer("ping"), zmq::send_flags::none);
    zmq::message_t m;
    ASSERT_TRUE(rep.recv(m));
    EXPECT_EQ(m.to_string(), "ping");
    int major, minor, patch;
    zmq_version(&major, &minor, &patch);
    RecordProperty("libzmq", std::to_string(major) + "." + std::to_string(minor) + "." + std::to_string(patch));
}
