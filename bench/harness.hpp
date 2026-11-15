#pragma once

// Library-agnostic benchmark kernels, in the spirit of libzmq's perf tools:
//  - PUB/SUB throughput: the subscriber times first..last message received;
//  - REQ/REP latency: the requester times every individual round trip.

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "backend.hpp"
#include "stats.hpp"

namespace bench {

struct Config {
    int io_threads = 1;
    int hwm = 0;       ///< 0 = unlimited (lossless PUB/SUB)
    int pin_base = -1; ///< CPU layout: sub/rep app, its I/O, pub/req app, its I/O
};

struct ThrResult {
    std::size_t size = 0;
    std::size_t sent = 0;
    std::size_t received = 0;
    double elapsed_s = 0;
    double msgs_per_s = 0;
    double mb_per_s = 0;
    double loss_pct = 0;
    CpuTimes cpu;
};

struct LatResult {
    std::size_t size = 0;
    std::size_t count = 0;
    double avg_us = 0, p50_us = 0, p90_us = 0, p99_us = 0, p999_us = 0, max_us = 0;
    CpuTimes cpu;
};

namespace detail {
constexpr unsigned char probe_tag = 0xA5;
constexpr unsigned char payload_tag = 0x00;

/// Rates from the subscriber's first..last timestamps (`received - 1` intervals).
inline void finish_thr(ThrResult& res, std::size_t size, std::size_t count, clock::time_point t_first,
                       clock::time_point t_last) {
    res.elapsed_s = seconds(t_last - t_first);
    const double msgs = res.received > 1 ? static_cast<double>(res.received - 1) : 0.0;
    res.msgs_per_s = res.elapsed_s > 0 ? msgs / res.elapsed_s : 0;
    res.mb_per_s = res.msgs_per_s * static_cast<double>(size) / 1e6;
    res.loss_pct = 100.0 * (1.0 - static_cast<double>(res.received) / static_cast<double>(count));
}

/// Latency statistics from per-round-trip samples (sorts `rtt_ns`).
inline LatResult finish_lat(std::vector<std::int64_t>& rtt_ns, std::size_t size, CpuTimes cpu) {
    LatResult res;
    res.cpu = cpu;
    res.size = size;
    res.count = rtt_ns.size();
    double sum = 0;
    for (auto v : rtt_ns) sum += static_cast<double>(v);
    std::sort(rtt_ns.begin(), rtt_ns.end());
    auto us = [](std::int64_t ns) { return static_cast<double>(ns) / 1000.0; };
    res.avg_us = sum / static_cast<double>(rtt_ns.size()) / 1000.0;
    res.p50_us = us(percentile(rtt_ns, 50));
    res.p90_us = us(percentile(rtt_ns, 90));
    res.p99_us = us(percentile(rtt_ns, 99));
    res.p999_us = us(percentile(rtt_ns, 99.9));
    res.max_us = us(rtt_ns.back());
    return res;
}

} // namespace detail

/// PUB/SUB throughput over loopback TCP with separate contexts for each side
/// (as with libzmq's two-process local_thr/remote_thr).
template <class L>
ThrResult run_pubsub_thr(const Config& cfg, std::size_t size, std::size_t count) {
    using namespace detail;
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

    std::atomic<bool> ready{false};
    std::atomic<bool> failed{false};
    ThrResult res;
    res.size = size;
    res.sent = count;
    const bool lossy = cfg.hwm > 0;
    clock::time_point t_first{}, t_last{};

    const CpuTimes cpu0 = process_cpu();

    std::thread subscriber([&] {
        pin_current_thread(cfg.pin_base);
        L::set_rcvtimeo(sub, 10'000);
        typename L::message_t m;
        // 1. Wait for the first probe: the subscription is now active.
        for (;;) {
            if (!L::recv(sub, m)) {
                failed = true;
                ready = true;
                return;
            }
            if (L::size(m) == size && L::data(m)[0] == probe_tag) break;
        }
        ready.store(true, std::memory_order_release);
        // 2. Skip in-flight probes; the clock starts at the first payload message.
        do {
            if (!L::recv(sub, m)) {
                failed = true;
                return;
            }
        } while (L::data(m)[0] == probe_tag);
        t_first = clock::now();
        std::size_t received = 1;
        if (lossy) L::set_rcvtimeo(sub, 1000);
        t_last = t_first;
        while (received < count) {
            if (!L::recv(sub, m)) {
                if (!lossy) failed = true;
                break;
            }
            if (L::size(m) != size) {
                failed = true;
                break;
            }
            ++received;
            if (lossy) t_last = clock::now();
        }
        if (!lossy) t_last = clock::now();
        res.received = received;
    });

    std::thread publisher([&] {
        pin_current_thread(cfg.pin_base >= 0 ? cfg.pin_base + 2 : -1);
        while (!ready.load(std::memory_order_acquire)) {
            auto probe = L::make_msg(size);
            L::data(probe)[0] = probe_tag;
            L::send(pub, probe);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if (failed) return;
        for (std::size_t i = 0; i < count; ++i) {
            auto m = L::make_msg(size);
            L::data(m)[0] = payload_tag;
            if (!L::send(pub, m)) {
                failed = true;
                return;
            }
        }
    });

    publisher.join();
    subscriber.join();
    res.cpu = process_cpu() - cpu0;
    if (failed) throw std::runtime_error(std::string(L::name) + ": PUB/SUB throughput run failed (size " +
                                         std::to_string(size) + ")");

    finish_thr(res, size, count, t_first, t_last);
    return res;
}

/// REQ/REP round-trip latency over loopback TCP. The reply is sent straight
/// back to the requester, which re-sends it (as libzmq's remote_lat does).
template <class L>
LatResult run_reqrep_lat(const Config& cfg, std::size_t size, std::size_t count, std::size_t warmup) {
    using namespace detail;
    auto rep_ctx = L::make_context(cfg.io_threads, cfg.pin_base >= 0 ? cfg.pin_base + 1 : -1);
    auto req_ctx = L::make_context(cfg.io_threads, cfg.pin_base >= 0 ? cfg.pin_base + 3 : -1);
    auto rep = L::make_socket(*rep_ctx, Kind::rep);
    L::set_hwm(rep, cfg.hwm);
    const std::string ep = L::bind(rep);
    auto req = L::make_socket(*req_ctx, Kind::req);
    L::set_hwm(req, cfg.hwm);
    L::connect(req, ep);
    L::set_rcvtimeo(rep, 10'000);
    L::set_rcvtimeo(req, 10'000);

    const std::size_t total = warmup + count;
    std::atomic<bool> failed{false};
    std::thread server([&] {
        pin_current_thread(cfg.pin_base);
        typename L::message_t m;
        for (std::size_t i = 0; i < total; ++i) {
            if (!L::recv(rep, m) || !L::send(rep, m)) {
                failed = true;
                return;
            }
        }
    });

    std::vector<std::int64_t> rtt_ns;
    rtt_ns.reserve(count);
    const CpuTimes cpu0 = process_cpu();
    std::thread client([&] {
        pin_current_thread(cfg.pin_base >= 0 ? cfg.pin_base + 2 : -1);
        auto m = L::make_msg(size);
        std::memset(L::data(m), 'x', size);
        for (std::size_t i = 0; i < total && !failed; ++i) {
            const auto t0 = clock::now();
            if (!L::send(req, m) || !L::recv(req, m)) {
                failed = true;
                break;
            }
            const auto t1 = clock::now();
            if (L::size(m) != size) {
                failed = true;
                break;
            }
            if (i >= warmup) rtt_ns.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
        }
    });
    client.join();
    server.join();
    if (failed || rtt_ns.empty())
        throw std::runtime_error(std::string(L::name) + ": REQ/REP latency run failed (size " +
                                 std::to_string(size) + ")");

    return finish_lat(rtt_ns, size, process_cpu() - cpu0);
}

} // namespace bench
