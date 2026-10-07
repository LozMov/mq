#pragma once

#include <chrono>
#include <functional>
#include <string>
#include <thread>

#include "mq/mq.hpp"

namespace mq::test {

/// Polls `pred` until true or the timeout expires.
inline bool eventually(const std::function<bool()>& pred,
                       std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return pred();
}

/// Binds to an ephemeral loopback port and returns the concrete endpoint.
inline std::string bind_ephemeral(mq::socket& s) {
    s.bind("tcp://127.0.0.1:*");
    return s.get(mq::opt::last_endpoint);
}

inline void set_timeouts(mq::socket& s, int ms = 5000) {
    s.set(mq::opt::rcvtimeo, ms);
    s.set(mq::opt::sndtimeo, ms);
    s.set(mq::opt::linger, 0);
}

/// Blocking receive of a string with the socket's rcvtimeo; "" + failure flag on error.
inline std::string recv_str(mq::socket& s, bool* ok = nullptr) {
    auto r = s.recv();
    if (ok) *ok = r.has_value();
    return r ? r->to_string() : std::string{};
}

} // namespace mq::test
