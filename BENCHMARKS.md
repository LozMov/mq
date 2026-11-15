# mq vs libzmq — benchmark results

**Test setup**
- Command: `bench/scripts/run_sweep.sh build`, i.e. `mq_bench --runs 5`, run on 2026-11-13.
- Libraries: libzmq 4.3.5 (Conan, static, Release) vs mq (Release, GCC 13.3, `-O3`,
  `MQ_MESSAGE_POOL=ON`, the default).
- `coro` is mq again, driven by coroutines (`async_socket`, one `event_loop` per side, in
  the same thread layout as the blocking `mq` runs).
- Both use the system allocator (glibc 2.39 `malloc`) unless a row says otherwise.
- Host: WSL2 (kernel 6.18), 20 hardware threads, loopback TCP (`tcp://127.0.0.1`).
- Each side has its own context with 1 I/O thread. HWM is 0 (lossless). No CPU pinning.
- Each number is the median of 5 runs. The runs alternate mq, zmq, coro, mq, …
- The raw per-run data is in `bench-results.csv`.

## PUB/SUB throughput

The subscriber times the stream from its first message to its last. Each send
allocates a new message, in every library.

| size (B) | mq msg/s | zmq msg/s | coro msg/s | mq MB/s | zmq MB/s | coro MB/s | mq / zmq | coro / mq |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 8 | 9.85M | 8.61M | 9.56M | 79 | 69 | 77 | 1.14x | 0.97x |
| 16 | 9.39M | 6.94M | 8.79M | 150 | 111 | 141 | 1.35x | 0.94x |
| 32 | 8.80M | 6.49M | 8.15M | 282 | 208 | 261 | 1.36x | 0.93x |
| 64 | 7.37M | 4.61M | 6.40M | 472 | 295 | 410 | 1.60x | 0.87x |
| 128 | 7.68M | 1.79M | 6.79M | 983 | 230 | 869 | 4.28x | 0.88x |
| 256 | 5.68M | 1.32M | 5.10M | 1454 | 337 | 1306 | 4.31x | 0.90x |
| 512 | 4.85M | 888k | 5.58M | 2481 | 455 | 2858 | 5.46x | 1.15x |
| 1024 | 3.26M | 484k | 3.21M | 3338 | 496 | 3285 | 6.74x | 0.98x |
| 2048 | 1.77M | 278k | 1.92M | 3628 | 569 | 3929 | 6.38x | 1.08x |
| 4096 | 984k | 159k | 968k | 4032 | 652 | 3966 | 6.18x | 0.98x |
| 8192 | 342k | 128k | 354k | 2799 | 1051 | 2901 | 2.66x | 1.04x |
| 16384 | 157k | 81k | 161k | 2576 | 1328 | 2630 | 1.94x | 1.02x |
| 32768 | 73k | 51k | 70k | 2402 | 1667 | 2290 | 1.44x | 0.95x |
| 65536 | 40k | 34k | 39k | 2636 | 2227 | 2552 | 1.18x | 0.97x |

Run-to-run spread is usually 3–10%, and reached about 15% for a few sizes.

### Allocator reference

Most of the gap from 64 B to 8 KB comes from mq's message-body pool, not from
the protocol code. Message bodies are allocated on one thread and freed on
another, and glibc `malloc` serialises that pattern on its arena locks. For
reference, here are both libraries with jemalloc preloaded
(`LD_PRELOAD=libjemalloc.so.2`). mq is built with `MQ_MESSAGE_POOL=OFF` for
these rows. This table comes from an earlier sweep on the same day, so its
mq and zmq columns differ a little from the table above:

| size (B) | mq, pool | mq, no pool, glibc¹ | mq, no pool, jemalloc | zmq, glibc | zmq, jemalloc |
|---:|---:|---:|---:|---:|---:|
| 64 | 7.75M | 6.1M | 7.93M | 4.30M | 5.94M |
| 1024 | 2.71M | 0.78M | 3.57M | 428k | 1.58M |
| 4096 | 828k | 0.31M | 718k | 125k | 426k |
| 65536 | 49k | 46k | 43k | 40k | 35k |

¹ The "no pool, glibc" column comes from a separate A/B run on the same day
(3 rounds × 3 runs). The other columns come from the sweep and the jemalloc
run. With the same allocator, mq still leads libzmq: by 1.3x at 64 B, 2.3x at
1 KB and 1.7x at 4 KB.

## REQ/REP round-trip latency (µs)

| size (B) | mq p50 | zmq p50 | coro p50 | mq p99 | zmq p99 | coro p99 | mq p99.9 | zmq p99.9 | coro p99.9 |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 8 | 82.7 | 86.8 | 82.4 | 284 | 291 | 275 | 568 | 544 | 524 |
| 64 | 89.6 | 96.8 | 91.6 | 257 | 298 | 264 | 668 | 732 | 593 |
| 256 | 101.6 | 111.7 | 102.4 | 319 | 367 | 312 | 757 | 680 | 701 |
| 1024 | 102.5 | 107.1 | 105.1 | 306 | 321 | 314 | 763 | 756 | 724 |
| 4096 | 102.9 | 108.9 | 104.7 | 312 | 344 | 319 | 822 | 662 | 743 |
| 16384 | 108.0 | 118.0 | 114.3 | 331 | 409 | 346 | 725 | 854 | 736 |
| 65536 | 122.2 | 128.0 | 125.2 | 391 | 436 | 432 | 924 | 950 | 1000 |

## Two-process cross-check (single run, 64 B)

| tool | mq | zmq |
|---|---:|---:|
| `local_thr`/`remote_thr`, 1M messages | 8.66M msg/s | 5.25M msg/s |
| `local_lat`/`remote_lat`, 10k round trips (libzmq-style one-way average) | 55.8 µs | 56.8 µs |

## Reading the numbers

- **Coroutines.** Driving mq through `async_socket` costs little.
  - Throughput: `coro` is within 0–13% of blocking `mq`. Medians at 8 B–256 B
    are 3–13% lower, and from 512 B up the differences are within run-to-run
    noise. The extra cost is the awaiter on every operation. Receives usually
    complete without suspending, because each `async_recv` first tries a
    non-blocking receive.
  - Latency: `coro` p50 is 0–6% above `mq`. A suspended request parks in
    `epoll_wait` on the event loop instead of `poll` on the socket's fd, which
    adds about 1–6 µs per round trip.

- **Throughput.** For small and medium messages, the limit is per-message
  allocation, not syscalls.
  - mq makes very few syscalls per message. For 200k 64-byte messages,
    `strace -c` counts about 210 `sendmsg` and 190 `epoll_wait` for mq, versus
    about 1,600 `sendto` and 3,300 `epoll_wait` for libzmq.
  - Before the pool, `strace` showed about 141k `futex` and 70k `mprotect`
    calls in one throughput run, all from glibc `malloc`/`free`. With the pool
    they drop to about 25k and 23k. Most of what remains is fresh memory for
    the backlog that builds up while strace slows the I/O thread.
  - Bodies over 1 KB are sent as their own iovec in the same `sendmsg` call
    instead of being copied. Large frames are read directly into the message
    body.
  - Messages up to 56 B are stored inline and never allocate, so the 8–32 B
    rows don't depend on the allocator.
- **io_uring.** We evaluated it and did not adopt it.
  - Throughput already batches about 1,000 messages per `sendmsg`.
  - Each latency round trip costs 6 thread wake-ups plus about 18 short
    syscalls. io_uring removes syscalls, not wake-ups.
- **Latency.** The two libraries are effectively tied.
  - On WSL2, a loopback round trip costs about 80–130 µs no matter which
    library is used. Thread wake-ups and the virtualised network stack
    dominate that cost, not the messaging code.
  - Don't rely on these absolute values. Bare-metal Linux usually gives a few
    tens of µs per round trip.
- **Caveats**
  - This is a single host, measured in-process with two contexts.
  - Absolute numbers on this host drift by tens of percent from day to day,
    for both libraries. Compare rows measured on the same day only.
  - Pinning (`--pin`) made little difference under WSL2.
