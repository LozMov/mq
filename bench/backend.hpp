#pragma once

// Uniform facade over mq and libzmq (cppzmq) so that one templated harness
// drives both. Both backends allocate a fresh message per send, use the same
// HWM settings and the same number of I/O threads.

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <zmq.hpp>

#include "mq/mq.hpp"

namespace bench {

enum class Kind { pub, sub, req, rep };

struct MqLib {
    static constexpr std::string_view name = "mq";
    using context_t = mq::context;
    using socket_t = mq::socket;
    using message_t = mq::message;

    static std::unique_ptr<context_t> make_context(int io_threads, int cpu_base) {
        return std::make_unique<context_t>(mq::context_options{io_threads, cpu_base});
    }
    static socket_t make_socket(context_t& ctx, Kind k) {
        static constexpr mq::socket_type map[] = {mq::socket_type::pub, mq::socket_type::sub,
                                                  mq::socket_type::req, mq::socket_type::rep};
        socket_t s(ctx, map[static_cast<int>(k)]);
        s.set(mq::opt::linger, 0);
        return s;
    }
    static std::string bind(socket_t& s, const std::string& ep = "tcp://127.0.0.1:*") {
        s.bind(ep);
        return s.get(mq::opt::last_endpoint);
    }
    static void connect(socket_t& s, const std::string& ep) { s.connect(ep); }
    static void set_hwm(socket_t& s, int hwm) {
        s.set(mq::opt::sndhwm, hwm);
        s.set(mq::opt::rcvhwm, hwm);
    }
    static void subscribe_all(socket_t& s) { s.set(mq::opt::subscribe, ""); }
    static void set_rcvtimeo(socket_t& s, int ms) { s.set(mq::opt::rcvtimeo, ms); }

    static message_t make_msg(std::size_t size) { return message_t(size); }
    static unsigned char* data(message_t& m) { return static_cast<unsigned char*>(m.data()); }
    static std::size_t size(const message_t& m) { return m.size(); }
    static bool send(socket_t& s, message_t& m) { return s.send(m).has_value(); }
    static bool send_dontwait(socket_t& s, message_t& m) { return s.send(m, mq::send_flags::dontwait).has_value(); }
    static std::optional<std::size_t> recv(socket_t& s, message_t& m) {
        auto r = s.recv(m);
        if (!r) return std::nullopt;
        return *r;
    }
    static std::optional<std::size_t> recv_dontwait(socket_t& s, message_t& m) {
        auto r = s.recv(m, mq::recv_flags::dontwait);
        if (!r) return std::nullopt;
        return *r;
    }
};

struct ZmqLib {
    static constexpr std::string_view name = "zmq";
    using context_t = zmq::context_t;
    using socket_t = zmq::socket_t;
    using message_t = zmq::message_t;

    static std::unique_ptr<context_t> make_context(int io_threads, int cpu_base) {
        auto ctx = std::make_unique<context_t>(io_threads);
#ifdef ZMQ_THREAD_AFFINITY_CPU_ADD
        if (cpu_base >= 0)
            for (int i = 0; i < io_threads; ++i) zmq_ctx_set(ctx->handle(), ZMQ_THREAD_AFFINITY_CPU_ADD, cpu_base + i);
#else
        (void)cpu_base;
#endif
        return ctx;
    }
    static socket_t make_socket(context_t& ctx, Kind k) {
        static constexpr zmq::socket_type map[] = {zmq::socket_type::pub, zmq::socket_type::sub,
                                                   zmq::socket_type::req, zmq::socket_type::rep};
        socket_t s(ctx, map[static_cast<int>(k)]);
        s.set(zmq::sockopt::linger, 0);
        return s;
    }
    static std::string bind(socket_t& s, const std::string& ep = "tcp://127.0.0.1:*") {
        s.bind(ep);
        return s.get(zmq::sockopt::last_endpoint);
    }
    static void connect(socket_t& s, const std::string& ep) { s.connect(ep); }
    static void set_hwm(socket_t& s, int hwm) {
        s.set(zmq::sockopt::sndhwm, hwm);
        s.set(zmq::sockopt::rcvhwm, hwm);
    }
    static void subscribe_all(socket_t& s) { s.set(zmq::sockopt::subscribe, ""); }
    static void set_rcvtimeo(socket_t& s, int ms) { s.set(zmq::sockopt::rcvtimeo, ms); }

    static message_t make_msg(std::size_t size) { return message_t(size); }
    static unsigned char* data(message_t& m) { return static_cast<unsigned char*>(m.data()); }
    static std::size_t size(const message_t& m) { return m.size(); }
    static bool send(socket_t& s, message_t& m) { return s.send(m, zmq::send_flags::none).has_value(); }
    static bool send_dontwait(socket_t& s, message_t& m) {
        return s.send(m, zmq::send_flags::dontwait).has_value();
    }
    static std::optional<std::size_t> recv(socket_t& s, message_t& m) {
        auto r = s.recv(m, zmq::recv_flags::none);
        if (!r) return std::nullopt;
        return *r;
    }
    static std::optional<std::size_t> recv_dontwait(socket_t& s, message_t& m) {
        auto r = s.recv(m, zmq::recv_flags::dontwait);
        if (!r) return std::nullopt;
        return *r;
    }
};

} // namespace bench
