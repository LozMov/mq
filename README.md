# mq

A ZeroMQ-inspired messaging library in C++23. It implements the **PUB/SUB** and
**REQ/REP** patterns over TCP and speaks **ZMTP 3.1** (NULL security), so mq
sockets interoperate with libzmq peers. It offers blocking and non-blocking
calls, `poll()`, and C++20 coroutines.

```cpp
#include <mq/mq.hpp>

mq::context ctx;                                  // 1 I/O thread by default
mq::socket rep(ctx, mq::socket_type::rep);
rep.bind("tcp://*:5555");

mq::socket req(ctx, mq::socket_type::req);
req.connect("tcp://localhost:5555");
req.send("hello");                                // result<std::size_t>
auto msg = rep.recv();                            // result<mq::message>
rep.send(std::move(*msg));
auto reply = req.recv();
```

Errors come back as `std::expected<T, std::error_code>` (`mq::result<T>`).
Use `mq::errc::again` (would block or timed out), `mq::errc::fsm` (REQ/REP
state), and `mq::errc::terminated` (context shut down). Setup calls (`bind`,
`connect`, `set`) throw `mq::error`.

Options are typed tags:

```cpp
sub.set(mq::opt::subscribe, "news.");
sub.set(mq::opt::rcvhwm, 0);                      // unlimited
sub.set(mq::opt::rcvtimeo, 500);                  // ms
std::string ep = pub.get(mq::opt::last_endpoint); // after bind("tcp://127.0.0.1:*")
```

The supported options are `sndhwm`/`rcvhwm` (default 1000 messages), `linger`
(default -1), `sndtimeo`/`rcvtimeo`, `reconnect_ivl`/`reconnect_ivl_max`,
`maxmsgsize`, `handshake_ivl`, `subscribe`/`unsubscribe`, `last_endpoint` and
`zmtp_minor`.

### Coroutines

```cpp
#include <mq/coro/async_socket.hpp>

mq::task<void> echo(mq::async_socket& s) {
    for (;;) {
        auto m = co_await s.async_recv();          // suspends only if nothing is queued
        if (!m) co_return;
        co_await s.async_send(std::move(*m));
    }
}

mq::event_loop loop;
mq::async_socket rep(loop, mq::socket(ctx, mq::socket_type::rep));
loop.spawn(echo(rep));
loop.run();
```

Coroutines are only ever resumed on the thread that runs `event_loop::run()`,
never on mq's I/O threads. Each awaitable first tries the operation without
blocking, and suspends only when the socket is not ready. `async_recv(timeout)`
takes a timeout; when it expires the call returns `errc::again`.

To use another reactor, register `socket::fd()` with it and call
`socket::events()`; this works like `ZMQ_FD`/`ZMQ_EVENTS`.

## Building

You need Conan 2, CMake ≥ 3.28 and GCC 13 or newer.

```sh
conan install . --output-folder=build --build=missing
cmake --preset conan-release
cmake --build --preset conan-release
ctest --preset conan-release            # labels: unit, integration, interop, coro, bench
```

CMake options:
- `MQ_BUILD_TESTS`, `MQ_BUILD_BENCH`, `MQ_BUILD_EXAMPLES` (all `ON` by default).
- `MQ_SANITIZE` = `address;undefined` or `thread`.

A sanitizer tree can reuse the Release Conan dependencies:

```sh
cmake -S . -B build-asan -DCMAKE_TOOLCHAIN_FILE=build/conan_toolchain.cmake \
      -DCMAKE_BUILD_TYPE=Debug -DCMAKE_MAP_IMPORTED_CONFIG_DEBUG=Release \
      -DMQ_SANITIZE="address;undefined" -DMQ_BUILD_BENCH=OFF -DMQ_BUILD_EXAMPLES=OFF
cmake --build build-asan -j && (cd build-asan && ctest -j8)

# TSan: same with -DMQ_SANITIZE=thread in build-tsan; skip interop (libzmq is not
# instrumented). Recent kernels need ASLR off for TSan:
(cd build-tsan && setarch $(uname -m) -R ctest -j8 -LE interop)
```

libzmq (via `cppzmq`) is used only by the tests and the benchmarks. The `mq`
library itself depends only on the C++ standard library and pthreads.

## Architecture

The design follows libzmq's.

```
 user thread                         I/O thread (epoll reactor)
 ───────────                         ──────────────────────────
 mq::socket ─ SocketBase              Listener / Connecter (reconnect + backoff)
   │  routing: Pub/Sub/Req/Rep          │
   │                                    ▼
   ├── Pipe ── out: ypipe<message> ──▶ Engine ── ZMTP 3.1 codec ── TCP fd
   │           in:  ypipe<message> ◀──   (greeting, READY, frames,
   │                                      SUBSCRIBE/CANCEL, PING/PONG)
   └── Mailbox (eventfd)  ◀── commands ──  IoThread Mailbox (eventfd)
```

- **`context`** owns N `IoThread`s. Each I/O thread runs an `epoll` reactor
  (level-triggered, with a timer map) and has its own command mailbox. New
  connections go to the least-loaded thread. Destroying the context makes
  blocked calls return `errc::terminated`. The threads are joined once the last
  socket is closed, so destroying the context never hangs.
- **SPSC queue (`src/util/ypipe.hpp`)** is a port of libzmq's `ypipe`. It is an
  unbounded chunked queue with a single shared atomic pointer.
  - Writes become visible only on `flush()`, and an incomplete write (a
    multipart frame with MORE set) stays hidden. Multipart messages therefore
    appear all at once.
  - `flush()` returns false only when the reader has gone to sleep. That is the
    only moment a wakeup is sent, so the hot path has no syscalls.
- **Mailboxes** are a ypipe of commands, a producer-side mutex and an eventfd.
  An atomic "signalled" flag lets `send()`/`recv(dontwait)` check for commands
  without a syscall.
- **Pipes** connect a socket to an engine. They are refcounted, and every
  command that refers to a pipe holds a reference to it. Each side clears its
  own end pointer, which avoids libzmq's term/ack handshake.
- **HWM** is counted in whole messages per pipe direction.
  - The writer checks a counter published by the reader.
  - On a full pipe the writer sets a `writer_waiting` flag and re-checks
    (Dekker-style), so no wakeup is lost. The reader posts one
    `activate_write` command when it frees space.
  - PUB drops messages for subscribers at their HWM. REQ blocks. A full
    inbound pipe makes the engine stop reading, so TCP pushes back on the
    sender.
- **`mq::message`** is 64 bytes.
  - Bodies up to 56 bytes are stored inline.
  - Larger bodies use one allocation (refcount header followed by the body).
    Zero-copy messages wrap a user buffer; static messages are non-owning.
  - Refcounting is atomic only after `share()`. PUB fan-out adds N−1
    references with a single atomic operation.
- **Engine I/O**
  - The greeting is sent at once, and the peer's greeting is parsed
    incrementally (libzmq sends it in pieces).
  - Output is written speculatively; `EPOLLOUT` is used only after `EAGAIN`.
  - Headers and small bodies are batched into a 64 KB buffer. Bodies over
    1 KB go out without copying as extra iovecs in the same `sendmsg`.
  - Reads use a 64 KB buffer. Large frame bodies are read straight into the
    message.
- **Routing**
  - PUB matches subscriptions in a prefix trie and fans out to the matching
    pipes. It accepts both ZMTP 3.1 `SUBSCRIBE`/`CANCEL` commands and the
    3.0-style `0x01`/`0x00`-prefixed frames.
  - SUB fair-queues over its pipes and filters locally with a refcounted trie.
    It sends commands to 3.1 peers and legacy frames to 3.0 peers.
  - REQ is a strict state machine: it sends an empty delimiter before each
    request, round-robins over peers, and accepts a reply only from the peer it
    asked.
  - REP fair-queues requests and returns each reply with that request's
    envelope.

### Differences from libzmq

- The pipe to a peer is created after the ZMTP handshake, which behaves like
  `ZMQ_IMMEDIATE=1`. Messages are never queued for a peer that is not
  connected. A REQ with no peers blocks, or returns `again` with
  `dontwait`/`sndtimeo`.
- A SUB announces its subscriptions from the I/O thread as soon as a handshake
  completes. The user thread does not need to call into the socket for this to
  happen.
- Only `tcp://` is supported, with NULL security only. There are no
  DEALER/ROUTER/XPUB/XSUB sockets, although mq interoperates with libzmq ones
  where ZMTP allows (REQ↔ROUTER, REP↔DEALER, SUB↔XPUB, PUB↔XSUB).
- The socket options `REQ_RELAXED`/`REQ_CORRELATE` are not implemented.

## Tests

| Label | What |
|---|---|
| `unit` | message, ypipe (incl. a 50M-item two-thread stress test), mailbox, reactor, endpoints, ZMTP codec (random split points, malformed input, greeting, READY), trie |
| `integration` | mq↔mq REQ/REP and PUB/SUB, multipart, large messages, HWM drop/lossless, reconnect and resubscribe, linger, shutdown, poll, options |
| `interop` | golden raw-TCP tests against libzmq 4.3.5, mq↔libzmq in all four directions for ZMTP 3.1 and 3.0, libzmq XPUB/XSUB used as oracles |
| `coro` | task chaining and exceptions, ping-pong, timeouts, 100 coroutines over 50 sockets, libzmq PUB → async SUB, loop teardown |
| `bench` | `mq_bench --quick` smoke run |

## Benchmark

`bench/mq_bench` runs the same templated harness against mq and libzmq. It
works in the style of libzmq's perf tools:

- **PUB/SUB throughput.** The subscriber times the stream from the first
  message to the last. Each side has its own context, and the HWM is unlimited
  (lossless) by default.
- **REQ/REP round-trip latency.** Every round trip is timed, and the report
  gives avg, p50, p90, p99, p99.9 and max.
- **Message sizes.** The sweep covers sizes from 8 B to 64 KB.
- **Runs.** Runs alternate between mq and libzmq, and the summary reports the
  median across runs.

```sh
build/bench/mq_bench                         # full sweep, 5 runs
build/bench/mq_bench --sizes 64,4096 --runs 3 --csv out.csv
build/bench/mq_bench --only lat --lat-count 50000 --pin 2
bench/scripts/run_sweep.sh build             # full sweep, writes a CSV
```

Two-process tools that take libzmq's argument order plus a library selector:

```sh
build/bench/local_thr  mq tcp://127.0.0.1:5555 64 1000000 &
build/bench/remote_thr mq tcp://127.0.0.1:5555 64 1000000
build/bench/local_lat  zmq tcp://127.0.0.1:5556 64 10000 &
build/bench/remote_lat zmq tcp://127.0.0.1:5556 64 10000
```

To keep the comparison fair, both libraries:

- allocate a fresh message per send;
- use the same HWM and the same number of I/O threads;
- set TCP_NODELAY;
- are built in Release mode.

CPU time is recorded per run. The harness checks message counts and sizes and
fails the run on any loss in lossless mode.

See `BENCHMARKS.md` for results.
