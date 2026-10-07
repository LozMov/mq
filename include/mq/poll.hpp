#pragma once

#include <chrono>
#include <span>

#include "mq/flags.hpp"
#include "mq/socket.hpp"

namespace mq {

struct poll_item {
    socket* sock = nullptr;  ///< either a socket ...
    int fd = -1;             ///< ... or a raw file descriptor (when sock == nullptr)
    poll_events events = poll_events::none;
    poll_events revents = poll_events::none;
};

/// Wait until at least one item is ready or the timeout expires (negative = infinite).
/// Returns the number of ready items.
result<int> poll(std::span<poll_item> items, std::chrono::milliseconds timeout);

} // namespace mq
