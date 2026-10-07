This project is a messaging library inspired by ZeroMQ.

# Building & Package Management

C++23 and modern CMake.

Conan 2 is the package manager.
```sh
conan install . --output-folder=build --build=missing   # once
cmake --preset conan-release && cmake --build build -j
cd build && ctest -j16                                   # labels: unit integration interop coro bench
```

Sanitizer trees (`build-asan`, `build-tsan`) reuse the Release Conan deps; see README.md.
TSan needs `setarch $(uname -m) -R` on this kernel and must skip the `interop` label.

# Layout

- `include/mq/` public API (`context`, `socket`, `message`, `poll`, `coro/`).
- `src/util` ypipe/yqueue (SPSC), `src/core` mailbox/reactor/io_thread/pipe,
  `src/transport` tcp listener/connecter, `src/zmtp` codec + engine, `src/socket` PUB/SUB/REQ/REP.
- `tests/` gtest suites (white-box tests may include `src/` headers via `mq_internal`).
- `bench/` mq vs libzmq harness (`mq_bench`, local/remote thr/lat tools).
- libzmq (cppzmq) is only linked by tests and benchmarks, never by `mq` itself.
