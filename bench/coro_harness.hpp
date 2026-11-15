#pragma once

// The harness kernels again, with every socket driven by coroutines
// (mq::async_socket on an mq::event_loop) instead of blocking calls. Thread and
// context layout match harness.hpp: each side runs its own event_loop on its
// own thread, so the difference from the "mq" rows is the coroutine and
// event_loop overhead.

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "harness.hpp"
#include "mq/coro/async_socket.hpp"
#include "mq/coro/event_loop.hpp"

namespace bench {

struct CoroLib {
    static constexpr std::string_view name = "coro";
};

namespace coro_detail {
using namespace std::chrono_literals;
using detail::payload_tag;
using detail::probe_tag;

inline unsigned char* data(mq::message& m) { return static_cast<unsigned char*>(m.data()); }

/// Sockets use linger 0, so a side that finished sending keeps its socket (and
/// loop) alive until the peer is done, as the blocking kernels do by joining
/// both threads before closing anything.
inline mq::task<void> wait_for(mq::event_loop& loop, const std::atomic<bool>& flag) {
    while (!flag.load(std::memory_order_acquire)) co_await loop.sleep_for(1ms);
}

struct ThrShared {
    std::size_t size, count;
    bool lossy;
    std::atomic<bool> ready{false};
    std::atomic<bool> failed{false};
    std::atomic<bool> sub_done{false};
    std::size_t received = 0;
    clock::time_point t_first{}, t_last{};
};

inline mq::task<void> subscribe(mq::async_socket& sub, ThrShared& s) {
    // 1. Wait for the first probe: the subscription is now active.
    for (;;) {
        auto m = co_await sub.async_recv(10s);
        if (!m) {
            s.failed = true;
            s.ready = true;
            co_return;
        }
        if (m->size() == s.size && data(*m)[0] == probe_tag) break;
    }
    s.ready.store(true, std::memory_order_release);
    // 2. Skip in-flight probes; the clock starts at the first payload message.
    for (;;) {
        auto m = co_await sub.async_recv(10s);
        if (!m) {
            s.failed = true;
            co_return;
        }
        if (data(*m)[0] != probe_tag) break;
    }
    s.t_first = s.t_last = clock::now();
    std::size_t received = 1;
    const auto timeout = s.lossy ? 1000ms : 10'000ms;
    while (received < s.count) {
        auto m = co_await sub.async_recv(timeout);
        if (!m) {
            if (!s.lossy) s.failed = true;
            break;
        }
        if (m->size() != s.size) {
            s.failed = true;
            break;
        }
        ++received;
        if (s.lossy) s.t_last = clock::now();
    }
    if (!s.lossy) s.t_last = clock::now();
    s.received = received;
}

inline mq::task<void> publish(mq::async_socket& pub, ThrShared& s) {
    while (!s.ready.load(std::memory_order_acquire)) {
        mq::message probe(s.size);
        data(probe)[0] = probe_tag;
        (void)co_await pub.async_send(std::move(probe));
        co_await pub.loop().sleep_for(1ms);
    }
    if (s.failed) co_return;
    for (std::size_t i = 0; i < s.count; ++i) {
        mq::message m(s.size);
        data(m)[0] = payload_tag;
        if (!co_await pub.async_send(std::move(m))) {
            s.failed = true;
            co_return;
        }
    }
    co_await wait_for(pub.loop(), s.sub_done);
}

inline mq::task<void> serve(mq::async_socket& rep, std::size_t total, std::atomic<bool>& failed,
                           const std::atomic<bool>& client_done) {
    for (std::size_t i = 0; i < total; ++i) {
        auto m = co_await rep.async_recv(10s);
        if (!m || !co_await rep.async_send(std::move(*m))) {
            failed = true;
            co_return;
        }
    }
    co_await wait_for(rep.loop(), client_done);
}

inline mq::task<void> request(mq::async_socket& req, std::size_t size, std::size_t total, std::size_t warmup,
                              std::atomic<bool>& failed, std::vector<std::int64_t>& rtt_ns) {
    mq::message m(size);
    std::memset(m.data(), 'x', size);
    for (std::size_t i = 0; i < total && !failed; ++i) {
        const auto t0 = clock::now();
        if (!co_await req.async_send(std::move(m))) {
            failed = true;
            co_return;
        }
        auto r = co_await req.async_recv(10s);
        if (!r) {
            failed = true;
            co_return;
        }
        const auto t1 = clock::now();
        m = std::move(*r);
        if (m.size() != size) {
            failed = true;
            co_return;
        }
        if (i >= warmup) rtt_ns.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
    }
}

/// Runs `make_task(async_socket&)` to completion on a fresh event_loop owned
/// by the calling thread; any exception marks the run as failed.
template <class MakeTask>
void run_on_loop(mq::socket&& sock, std::atomic<bool>& failed, MakeTask make_task) {
    try {
        mq::event_loop loop;
        mq::async_socket s(loop, std::move(sock));
        loop.run(make_task(s));
    } catch (const std::exception& e) {
        std::cerr << "coro: " << e.what() << "\n";
        failed = true;
    }
}
} // namespace coro_detail

inline ThrResult run_pubsub_thr_coro(const Config& cfg, std::size_t size, std::size_t count) {
    using namespace coro_detail;
    using L = MqLib;
    if (size == 0) throw std::invalid_argument("message size must be >= 1");

    auto sub_ctx = L::make_context(cfg.io_threads, cfg.pin_base >= 0 ? cfg.pin_base + 1 : -1);
    auto pub_ctx = L::make_context(cfg.io_threads, cfg.pin_base >= 0 ? cfg.pin_base + 3 : -1);
    auto sub = L::make_socket(*sub_ctx, Kind::sub);
    L::set_hwm(sub, cfg.hwm);
    L::subscribe_all(sub);
    const std::string ep = L::bind(sub);
    auto pub = L::make_socket(*pub_ctx, Kind::pub);
    L::set_hwm(pub, cfg.hwm);
    L::connect(pub, ep);

    ThrShared s{size, count, cfg.hwm > 0};
    const CpuTimes cpu0 = process_cpu();
    std::thread subscriber([&] {
        pin_current_thread(cfg.pin_base);
        run_on_loop(std::move(sub), s.failed, [&](mq::async_socket& a) { return subscribe(a, s); });
        s.ready = true; // never leave the publisher probing
        s.sub_done.store(true, std::memory_order_release);
    });
    std::thread publisher([&] {
        pin_current_thread(cfg.pin_base >= 0 ? cfg.pin_base + 2 : -1);
        run_on_loop(std::move(pub), s.failed, [&](mq::async_socket& a) { return publish(a, s); });
    });
    publisher.join();
    subscriber.join();

    ThrResult res;
    res.cpu = process_cpu() - cpu0;
    if (s.failed)
        throw std::runtime_error("coro: PUB/SUB throughput run failed (size " + std::to_string(size) + ")");
    res.size = size;
    res.sent = count;
    res.received = s.received;
    detail::finish_thr(res, size, count, s.t_first, s.t_last);
    return res;
}

inline LatResult run_reqrep_lat_coro(const Config& cfg, std::size_t size, std::size_t count, std::size_t warmup) {
    using namespace coro_detail;
    using L = MqLib;
    auto rep_ctx = L::make_context(cfg.io_threads, cfg.pin_base >= 0 ? cfg.pin_base + 1 : -1);
    auto req_ctx = L::make_context(cfg.io_threads, cfg.pin_base >= 0 ? cfg.pin_base + 3 : -1);
    auto rep = L::make_socket(*rep_ctx, Kind::rep);
    L::set_hwm(rep, cfg.hwm);
    const std::string ep = L::bind(rep);
    auto req = L::make_socket(*req_ctx, Kind::req);
    L::set_hwm(req, cfg.hwm);
    L::connect(req, ep);

    const std::size_t total = warmup + count;
    std::atomic<bool> failed{false};
    std::atomic<bool> client_done{false};
    std::vector<std::int64_t> rtt_ns;
    rtt_ns.reserve(count);
    std::thread server([&] {
        pin_current_thread(cfg.pin_base);
        run_on_loop(std::move(rep), failed,
                    [&](mq::async_socket& a) { return serve(a, total, failed, client_done); });
    });
    const CpuTimes cpu0 = process_cpu();
    std::thread client([&] {
        pin_current_thread(cfg.pin_base >= 0 ? cfg.pin_base + 2 : -1);
        run_on_loop(std::move(req), failed,
                    [&](mq::async_socket& a) { return request(a, size, total, warmup, failed, rtt_ns); });
        client_done.store(true, std::memory_order_release);
    });
    client.join();
    server.join();
    if (failed || rtt_ns.empty())
        throw std::runtime_error("coro: REQ/REP latency run failed (size " + std::to_string(size) + ")");
    return detail::finish_lat(rtt_ns, size, process_cpu() - cpu0);
}

} // namespace bench
