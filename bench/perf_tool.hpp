#pragma once

// Two-process tools mirroring libzmq's perf/ programs, plus a <lib> selector:
//   local_thr  <mq|zmq> <bind-endpoint>    <size> <count>   (SUB, prints throughput)
//   remote_thr <mq|zmq> <connect-endpoint> <size> <count>   (PUB)
//   local_lat  <mq|zmq> <bind-endpoint>    <size> <count>   (REP echo)
//   remote_lat <mq|zmq> <connect-endpoint> <size> <count>   (REQ, prints latency)
// PUB/SUB start-up is synchronised over a REQ/REP side channel on port+1 so
// that no message is lost to the slow-joiner effect.

#include <algorithm>
#include <cstdlib>
#include <format>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "backend.hpp"
#include "stats.hpp"

namespace bench::perf {

inline constexpr unsigned char probe_tag = 0xA5;

inline std::string side_channel(const std::string& ep) {
    const auto colon = ep.rfind(':');
    return ep.substr(0, colon + 1) + std::to_string(std::stoi(ep.substr(colon + 1)) + 1);
}

template <class L>
int local_thr(const std::string& ep, std::size_t size, std::size_t count) {
    auto ctx = L::make_context(1, -1);
    auto sub = L::make_socket(*ctx, Kind::sub);
    L::set_hwm(sub, 0);
    L::subscribe_all(sub);
    L::bind(sub, ep);
    auto rep = L::make_socket(*ctx, Kind::rep);
    L::bind(rep, side_channel(ep));

    typename L::message_t m;
    L::recv(rep, m); // "hello" from remote_thr
    do {
        L::recv(sub, m);
    } while (!(L::size(m) == size && L::data(m)[0] == probe_tag));
    auto go = L::make_msg(2);
    L::send(rep, go);
    do {
        L::recv(sub, m);
    } while (L::data(m)[0] == probe_tag);

    const auto t0 = clock::now();
    for (std::size_t i = 1; i < count; ++i) {
        if (!L::recv(sub, m) || L::size(m) != size) {
            std::cerr << "message of incorrect size received\n";
            return 1;
        }
    }
    const double secs = seconds(clock::now() - t0);
    const double rate = static_cast<double>(count - 1) / secs;
    std::cout << std::format("lib: {}\nmessage size: {} [B]\nmessage count: {}\nmean throughput: {:.0f} [msg/s]\n"
                             "mean throughput: {:.3f} [Mb/s]\n",
                             L::name, size, count, rate, rate * static_cast<double>(size) * 8 / 1e6);
    return 0;
}

template <class L>
int remote_thr(const std::string& ep, std::size_t size, std::size_t count) {
    auto ctx = L::make_context(1, -1);
    auto pub = L::make_socket(*ctx, Kind::pub);
    L::set_hwm(pub, 0);
    L::connect(pub, ep);
    auto req = L::make_socket(*ctx, Kind::req);
    L::connect(req, side_channel(ep));
    auto hello = L::make_msg(5);
    L::send(req, hello);
    typename L::message_t reply;
    while (!L::recv_dontwait(req, reply)) {
        auto probe = L::make_msg(size);
        L::data(probe)[0] = probe_tag;
        L::send(pub, probe);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    for (std::size_t i = 0; i < count; ++i) {
        auto m = L::make_msg(size);
        L::data(m)[0] = 0;
        L::send(pub, m);
    }
    // Linger is 0 in the backends: give the I/O thread time to flush.
    L::set_rcvtimeo(req, 0);
    std::this_thread::sleep_for(std::chrono::seconds(1));
    return 0;
}

template <class L>
int local_lat(const std::string& ep, std::size_t /*size*/, std::size_t count) {
    auto ctx = L::make_context(1, -1);
    auto rep = L::make_socket(*ctx, Kind::rep);
    L::bind(rep, ep);
    typename L::message_t m;
    for (std::size_t i = 0; i < count; ++i) {
        if (!L::recv(rep, m) || !L::send(rep, m)) return 1;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    return 0;
}

template <class L>
int remote_lat(const std::string& ep, std::size_t size, std::size_t count) {
    auto ctx = L::make_context(1, -1);
    auto req = L::make_socket(*ctx, Kind::req);
    L::connect(req, ep);
    auto m = L::make_msg(size);
    std::vector<std::int64_t> rtt;
    rtt.reserve(count);
    const auto start = clock::now();
    for (std::size_t i = 0; i < count; ++i) {
        const auto t0 = clock::now();
        if (!L::send(req, m) || !L::recv(req, m)) return 1;
        rtt.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(clock::now() - t0).count());
    }
    const double total_us = seconds(clock::now() - start) * 1e6;
    std::sort(rtt.begin(), rtt.end());
    std::cout << std::format("lib: {}\nmessage size: {} [B]\nroundtrip count: {}\naverage latency: {:.3f} [us]\n"
                             "rtt p50: {:.3f} [us]  p99: {:.3f} [us]  p99.9: {:.3f} [us]\n",
                             L::name, size, count, total_us / static_cast<double>(count) / 2,
                             static_cast<double>(percentile(rtt, 50)) / 1e3,
                             static_cast<double>(percentile(rtt, 99)) / 1e3,
                             static_cast<double>(percentile(rtt, 99.9)) / 1e3);
    return 0;
}

/// Dispatch "<prog> <lib> <endpoint> <size> <count>".
template <template <class> class Tool>
int main_for(int argc, char** argv, const char* what) {
    if (argc != 5) {
        std::cerr << "usage: " << argv[0] << " <mq|zmq> <endpoint> <message-size> <count>   (" << what << ")\n";
        return 2;
    }
    const std::string lib = argv[1];
    const std::string ep = argv[2];
    const auto size = static_cast<std::size_t>(std::stoull(argv[3]));
    const auto count = static_cast<std::size_t>(std::stoull(argv[4]));
    if (lib == "mq") return Tool<MqLib>::run(ep, size, count);
    if (lib == "zmq") return Tool<ZmqLib>::run(ep, size, count);
    std::cerr << "unknown lib '" << lib << "'\n";
    return 2;
}

#define MQ_BENCH_TOOL(fn)                                                                                   \
    template <class L>                                                                                      \
    struct fn##_tool {                                                                                      \
        static int run(const std::string& ep, std::size_t size, std::size_t count) {                        \
            return bench::perf::fn<L>(ep, size, count);                                                     \
        }                                                                                                   \
    };                                                                                                      \
    int main(int argc, char** argv) { return bench::perf::main_for<fn##_tool>(argc, argv, #fn); }

} // namespace bench::perf
