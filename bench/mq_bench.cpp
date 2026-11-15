// mq vs libzmq benchmark sweep (in-process, loopback TCP).
//
//   mq_bench [--sizes 8,64,1024] [--runs 5] [--io-threads 1] [--hwm 0]
//            [--thr-bytes 268435456] [--thr-max 5000000] [--lat-count 20000]
//            [--pin 0] [--only thr|lat] [--libs mq,zmq,coro] [--csv out.csv] [--quick]
//
// Libraries: "mq" and "zmq" use blocking calls; "coro" is mq driven by
// coroutines (async_socket on an event_loop per side).
// Runs are interleaved (mq, zmq, coro, mq, ...) so drift affects all equally;
// the summary reports the median across runs.

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <format>
#include <fstream>
#include <iostream>
#include <map>
#include <sstream>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "coro_harness.hpp"
#include "harness.hpp"

namespace {

struct Options {
    std::vector<std::size_t> sizes{8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536};
    int runs = 5;
    bench::Config cfg;
    std::size_t thr_bytes = 256u << 20;
    std::size_t thr_min = 20'000;
    std::size_t thr_max = 5'000'000;
    std::size_t lat_count = 20'000;
    std::size_t lat_warmup = 2'000;
    bool do_thr = true;
    bool do_lat = true;
    std::vector<std::string> libs{"mq", "zmq", "coro"};
    std::string csv;
};

[[noreturn]] void usage(const char* argv0) {
    std::cerr << "usage: " << argv0
              << " [--sizes a,b,c] [--runs N] [--io-threads N] [--hwm N] [--thr-bytes N] [--thr-max N]\n"
                 "       [--lat-count N] [--pin CPU] [--only thr|lat] [--libs mq,zmq,coro] [--csv FILE] [--quick]\n";
    std::exit(2);
}

std::vector<std::string> split(const std::string& s) {
    std::vector<std::string> out;
    std::stringstream ss(s);
    for (std::string item; std::getline(ss, item, ',');)
        if (!item.empty()) out.push_back(item);
    return out;
}

Options parse(int argc, char** argv) {
    Options o;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc) usage(argv[0]);
            return argv[++i];
        };
        if (a == "--sizes") {
            o.sizes.clear();
            for (auto& s : split(next())) o.sizes.push_back(std::stoul(s));
        } else if (a == "--runs") {
            o.runs = std::stoi(next());
        } else if (a == "--io-threads") {
            o.cfg.io_threads = std::stoi(next());
        } else if (a == "--hwm") {
            o.cfg.hwm = std::stoi(next());
        } else if (a == "--thr-bytes") {
            o.thr_bytes = std::stoull(next());
        } else if (a == "--thr-max") {
            o.thr_max = std::stoull(next());
        } else if (a == "--lat-count") {
            o.lat_count = std::stoull(next());
            o.lat_warmup = std::max<std::size_t>(o.lat_count / 10, 100);
        } else if (a == "--pin") {
            o.cfg.pin_base = std::stoi(next());
        } else if (a == "--only") {
            const auto w = next();
            o.do_thr = w == "thr";
            o.do_lat = w == "lat";
        } else if (a == "--libs") {
            o.libs = split(next());
            for (const auto& l : o.libs)
                if (l != "mq" && l != "zmq" && l != "coro") usage(argv[0]);
        } else if (a == "--csv") {
            o.csv = next();
        } else if (a == "--quick") {
            o.sizes = {64, 4096};
            o.runs = 1;
            o.thr_bytes = 1u << 20;
            o.thr_min = 2'000;
            o.lat_count = 500;
            o.lat_warmup = 100;
        } else {
            usage(argv[0]);
        }
    }
    return o;
}

struct Row {
    std::string lib, pattern;
    std::size_t size = 0;
    int run = 0;
    bench::ThrResult thr;
    bench::LatResult lat;
};

std::string human_rate(double v) {
    if (v >= 1e6) return std::format("{:.2f}M", v / 1e6);
    if (v >= 1e3) return std::format("{:.1f}k", v / 1e3);
    return std::format("{:.0f}", v);
}

void write_csv(const std::string& path, const std::vector<Row>& rows, const Options& o) {
    std::ofstream f(path);
    f << "lib,pattern,msg_size,run,io_threads,hwm,count,elapsed_s,msgs_per_s,mb_per_s,loss_pct,"
         "rtt_avg_us,rtt_p50_us,rtt_p90_us,rtt_p99_us,rtt_p999_us,rtt_max_us,cpu_user_s,cpu_sys_s\n";
    for (const auto& r : rows) {
        if (r.pattern == "pubsub_thr") {
            f << std::format("{},{},{},{},{},{},{},{:.6f},{:.1f},{:.3f},{:.4f},,,,,,,{:.4f},{:.4f}\n", r.lib,
                             r.pattern, r.size, r.run, o.cfg.io_threads, o.cfg.hwm, r.thr.received,
                             r.thr.elapsed_s, r.thr.msgs_per_s, r.thr.mb_per_s, r.thr.loss_pct, r.thr.cpu.user,
                             r.thr.cpu.sys);
        } else {
            f << std::format("{},{},{},{},{},{},{},,,,,{:.3f},{:.3f},{:.3f},{:.3f},{:.3f},{:.3f},{:.4f},{:.4f}\n",
                             r.lib, r.pattern, r.size, r.run, o.cfg.io_threads, o.cfg.hwm, r.lat.count,
                             r.lat.avg_us, r.lat.p50_us, r.lat.p90_us, r.lat.p99_us, r.lat.p999_us, r.lat.max_us,
                             r.lat.cpu.user, r.lat.cpu.sys);
        }
    }
}

template <class Get>
std::vector<double> collect(const std::vector<Row>& rows, const std::string& lib, const std::string& pattern,
                            std::size_t size, Get get) {
    std::vector<double> v;
    for (const auto& r : rows)
        if (r.lib == lib && r.pattern == pattern && r.size == size) v.push_back(get(r));
    return v;
}

/// Ratio columns, shown when both libraries ran: thr a/b, lat p50(b)/p50(a).
/// Either way > 1 means `a` is faster.
constexpr std::pair<std::string_view, std::string_view> ratio_pairs[] = {{"mq", "zmq"}, {"coro", "zmq"}, {"coro", "mq"}};

void print_summary(const std::vector<Row>& rows, const Options& o) {
    auto ran = [&](std::string_view lib) { return std::find(o.libs.begin(), o.libs.end(), lib) != o.libs.end(); };
    std::vector<std::pair<std::string_view, std::string_view>> ratios;
    for (const auto& p : ratio_pairs)
        if (ran(p.first) && ran(p.second)) ratios.push_back(p);
    auto ratio_header = [&] {
        std::string h;
        for (const auto& [a, b] : ratios) h += std::format(" {:>9}", std::format("{}/{}", a, b));
        return h;
    };
    auto ratio_cell = [](double num, double den) {
        return std::format(" {:>9}", den > 0 ? std::format("{:.2f}x", num / den) : std::string("-"));
    };

    if (o.do_thr) {
        std::cout << std::format("\nPUB/SUB throughput (median of {} runs, io_threads={}, hwm={})\n", o.runs,
                                 o.cfg.io_threads, o.cfg.hwm);
        std::string h = std::format("{:>8} |", "size");
        for (const auto& lib : o.libs) h += std::format(" {:>12} {:>6} {:>10} |", lib + " msg/s", "+-%", lib + " MB/s");
        h += ratio_header();
        std::cout << h << "\n" << std::string(h.size(), '-') << "\n";
        for (auto size : o.sizes) {
            auto rates = [&](std::string_view lib) {
                return collect(rows, std::string(lib), "pubsub_thr", size,
                               [](const Row& r) { return r.thr.msgs_per_s; });
            };
            std::string line = std::format("{:>8} |", size);
            for (const auto& lib : o.libs) {
                const auto v = rates(lib);
                const double m = bench::median(v);
                line += std::format(" {:>12} {:>6.1f} {:>10.1f} |", human_rate(m), bench::stddev_pct(v),
                                    m * static_cast<double>(size) / 1e6);
            }
            for (const auto& [a, b] : ratios) line += ratio_cell(bench::median(rates(a)), bench::median(rates(b)));
            std::cout << line << "\n";
        }
    }
    if (o.do_lat) {
        std::cout << std::format("\nREQ/REP round-trip latency in us (median of {} runs)\n", o.runs);
        std::string h = std::format("{:>8} |", "size");
        for (const auto& lib : o.libs)
            h += std::format(" {:>9} {:>9} {:>9} {:>10} |", lib + " avg", lib + " p50", lib + " p99", lib + " p99.9");
        h += ratio_header();
        std::cout << h << "\n" << std::string(h.size(), '-') << "\n";
        for (auto size : o.sizes) {
            auto med = [&](std::string_view lib, auto get) {
                return bench::median(collect(rows, std::string(lib), "reqrep_lat", size, get));
            };
            auto avg = [](const Row& r) { return r.lat.avg_us; };
            auto p50 = [](const Row& r) { return r.lat.p50_us; };
            auto p99 = [](const Row& r) { return r.lat.p99_us; };
            auto p999 = [](const Row& r) { return r.lat.p999_us; };
            std::string line = std::format("{:>8} |", size);
            for (const auto& lib : o.libs)
                line += std::format(" {:>9.1f} {:>9.1f} {:>9.1f} {:>10.1f} |", med(lib, avg), med(lib, p50),
                                    med(lib, p99), med(lib, p999));
            for (const auto& [a, b] : ratios) line += ratio_cell(med(b, p50), med(a, p50));
            std::cout << line << "\n";
        }
    }
    if (!ratios.empty()) std::cout << "(a/b > 1 means a is faster: higher throughput, or lower median latency)\n";
}

template <class L>
bench::ThrResult run_thr(const Options& o, std::size_t size, std::size_t count) {
    if constexpr (std::is_same_v<L, bench::CoroLib>)
        return bench::run_pubsub_thr_coro(o.cfg, size, count);
    else
        return bench::run_pubsub_thr<L>(o.cfg, size, count);
}

template <class L>
bench::LatResult run_lat(const Options& o, std::size_t size) {
    if constexpr (std::is_same_v<L, bench::CoroLib>)
        return bench::run_reqrep_lat_coro(o.cfg, size, o.lat_count, o.lat_warmup);
    else
        return bench::run_reqrep_lat<L>(o.cfg, size, o.lat_count, o.lat_warmup);
}

template <class L>
void run_one(const Options& o, std::size_t size, int run, std::vector<Row>& rows) {
    if (o.do_thr) {
        const std::size_t count = std::clamp(o.thr_bytes / size, o.thr_min, o.thr_max);
        Row r{std::string(L::name), "pubsub_thr", size, run, run_thr<L>(o, size, count), {}};
        std::cerr << std::format("  {:<4} thr  size={:<6} run={} {:>9} msg/s {:>9.1f} MB/s{}\n", L::name, size, run,
                                 human_rate(r.thr.msgs_per_s), r.thr.mb_per_s,
                                 r.thr.loss_pct > 0 ? std::format(" loss={:.2f}%", r.thr.loss_pct) : "");
        rows.push_back(std::move(r));
    }
    if (o.do_lat) {
        Row r{std::string(L::name), "reqrep_lat", size, run, {}, run_lat<L>(o, size)};
        std::cerr << std::format("  {:<4} lat  size={:<6} run={} p50={:.1f}us p99={:.1f}us\n", L::name, size, run,
                                 r.lat.p50_us, r.lat.p99_us);
        rows.push_back(std::move(r));
    }
}

} // namespace

int main(int argc, char** argv) {
    const Options o = parse(argc, argv);
    int zmaj, zmin, zpat;
    zmq_version(&zmaj, &zmin, &zpat);
    std::cout << std::format("mq_bench: mq vs libzmq {}.{}.{} over tcp://127.0.0.1, {} hardware threads\n", zmaj,
                             zmin, zpat, std::thread::hardware_concurrency());

    std::vector<Row> rows;
    try {
        for (auto size : o.sizes)
            for (int run = 0; run < o.runs; ++run)
                for (const auto& lib : o.libs) {
                    if (lib == "mq")
                        run_one<bench::MqLib>(o, size, run, rows);
                    else if (lib == "zmq")
                        run_one<bench::ZmqLib>(o, size, run, rows);
                    else if (lib == "coro")
                        run_one<bench::CoroLib>(o, size, run, rows);
                }
    } catch (const std::exception& e) {
        std::cerr << "benchmark failed: " << e.what() << "\n";
        return 1;
    }

    print_summary(rows, o);
    if (!o.csv.empty()) {
        write_csv(o.csv, rows, o);
        std::cout << "\nCSV written to " << o.csv << "\n";
    }
    return 0;
}
