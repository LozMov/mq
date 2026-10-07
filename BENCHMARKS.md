# mq vs libzmq — benchmark results

**Test setup**
- Command: `bench/scripts/run_sweep.sh build`, i.e. `mq_bench --runs 5`, run on 2026-10-01.
- Libraries: libzmq 4.3.5 (Conan, static, Release) vs mq (Release, GCC 13.3, `-O3`).
- Host: WSL2 (kernel 6.18), 20 hardware threads, loopback TCP (`tcp://127.0.0.1`).
- Each side has its own context with 1 I/O thread. HWM is 0 (lossless). No CPU pinning.
- Each number is the median of 5 runs. The runs alternate mq, zmq, mq, zmq, …
- The raw per-run data is in `bench-results.csv`.

## PUB/SUB throughput

The subscriber times the stream from its first message to its last. Each send
allocates a new message, in both libraries.

| size (B) | mq msg/s | zmq msg/s | mq MB/s | zmq MB/s | mq / zmq |
|---:|---:|---:|---:|---:|---:|
| 8 | 9.54M | 8.09M | 76 | 65 | 1.18x |
| 16 | 7.52M | 5.96M | 120 | 95 | 1.26x |
| 32 | 6.42M | 5.26M | 205 | 168 | 1.22x |
| 64 | 4.08M | 3.50M | 261 | 224 | 1.17x |
| 128 | 2.12M | 1.89M | 272 | 241 | 1.13x |
| 256 | 1.93M | 1.47M | 493 | 375 | 1.31x |
| 512 | 1.27M | 1.01M | 648 | 517 | 1.25x |
| 1024 | 740k | 519k | 758 | 532 | 1.43x |
| 2048 | 504k | 289k | 1032 | 592 | 1.74x |
| 4096 | 291k | 169k | 1194 | 690 | 1.73x |
| 8192 | 194k | 124k | 1586 | 1017 | 1.56x |
| 16384 | 109k | 78k | 1777 | 1279 | 1.39x |
| 32768 | 69k | 52k | 2270 | 1700 | 1.34x |
| 65536 | 40k | 35k | 2604 | 2264 | 1.15x |

Run-to-run spread is usually 3–10%, and reached 20% for a couple of sizes.

## REQ/REP round-trip latency (µs)

| size (B) | mq p50 | zmq p50 | mq p99 | zmq p99 | mq p99.9 | zmq p99.9 |
|---:|---:|---:|---:|---:|---:|---:|
| 8 | 81.6 | 86.6 | 237 | 275 | 498 | 582 |
| 64 | 130.2 | 129.2 | 325 | 362 | 709 | 710 |
| 256 | 92.3 | 98.7 | 244 | 286 | 625 | 691 |
| 1024 | 104.2 | 109.6 | 295 | 301 | 770 | 688 |
| 4096 | 95.9 | 98.3 | 292 | 280 | 621 | 740 |
| 16384 | 114.0 | 116.6 | 350 | 411 | 744 | 951 |
| 65536 | 124.3 | 138.2 | 392 | 438 | 934 | 1057 |

## Two-process cross-check (single run, 64 B)

| tool | mq | zmq |
|---|---:|---:|
| `local_thr`/`remote_thr`, 1M messages | 5.77M msg/s | 5.89M msg/s |
| `local_lat`/`remote_lat`, 10k round trips (libzmq-style one-way average) | 58.3 µs | 58.4 µs |

With publisher and subscriber in separate processes, the two libraries are on
par at small message sizes. The in-process sweep's 64 B advantage (1.17x) does
not show up here, so treat it as specific to the in-process setup. The
mid-size gains (1–8 KB) come from the zero-copy send/receive paths.

## Reading the numbers

- **Throughput.** mq is 1.1–1.3x ahead of libzmq for small messages and up to
  1.7x ahead at 2–8 KB.
  - For mid-size messages, mq sends bodies over 1 KB as their own iovec in the
    same `sendmsg` call instead of copying them. It also reads large frames
    directly into the message body.
  - For small messages, both libraries are limited by per-message allocation
    and queueing. mq makes far fewer syscalls per message: for 200k 64-byte
    messages, `strace -c` counts about 210 `sendmsg` and 190 `epoll_wait` for
    mq, versus about 1,600 `sendto` and 3,300 `epoll_wait` for libzmq.
- **Latency.** The two libraries are effectively tied.
  - On WSL2, a loopback round trip costs about 80–130 µs no matter which
    library is used. Thread wake-ups and the virtualised network stack
    dominate that cost, not the messaging code.
  - mq's tail (p99) is a little lower at most sizes.
  - Don't rely on these absolute values. Bare-metal Linux usually gives a few
    tens of µs per round trip.
- **Caveats**
  - This is a single host, measured in-process with two contexts. The
    two-process tools (`local_thr`/`remote_thr`, `local_lat`/`remote_lat`)
    give a cross-check closer to libzmq's own perf numbers.
  - Pinning (`--pin`) made little difference under WSL2.
