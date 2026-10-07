#include "mq/poll.hpp"

#include <cerrno>
#include <chrono>
#include <poll.h>
#include <vector>

#include "socket/socket_base.hpp"

namespace mq {

result<int> poll(std::span<poll_item> items, std::chrono::milliseconds timeout) {
    using clock = std::chrono::steady_clock;
    const bool infinite = timeout.count() < 0;
    const auto deadline = clock::now() + (infinite ? std::chrono::milliseconds(0) : timeout);

    std::vector<pollfd> fds(items.size());
    for (std::size_t i = 0; i < items.size(); ++i) {
        const poll_item& it = items[i];
        if (it.sock) {
            fds[i] = {it.sock->fd(), POLLIN, 0};
        } else {
            short ev = 0;
            if (any(it.events & poll_events::pollin)) ev |= POLLIN;
            if (any(it.events & poll_events::pollout)) ev |= POLLOUT;
            fds[i] = {it.fd, ev, 0};
        }
    }

    bool drain = false; // first pass: no syscalls for sockets
    for (;;) {
        int ready = 0;
        for (std::size_t i = 0; i < items.size(); ++i) {
            poll_item& it = items[i];
            it.revents = poll_events::none;
            if (!it.sock) continue;
            if (!it.sock->impl()) {
                it.revents = poll_events::pollerr;
                ++ready;
                continue;
            }
            const bool fd_ready = fds[i].revents & POLLIN;
            const poll_events ev = it.sock->impl()->events(drain && fd_ready);
            it.revents = ev & (it.events | poll_events::pollerr);
            if (any(it.revents)) ++ready;
        }

        int wait_ms = 0;
        if (ready == 0) {
            if (infinite) {
                wait_ms = -1;
            } else {
                auto left = std::chrono::ceil<std::chrono::milliseconds>(deadline - clock::now()).count();
                wait_ms = left > 0 ? static_cast<int>(left) : 0;
            }
        }
        for (auto& f : fds) f.revents = 0;
        const int rc = ::poll(fds.data(), fds.size(), wait_ms);
        if (rc < 0 && errno != EINTR) return std::unexpected(std::error_code(errno, std::system_category()));

        for (std::size_t i = 0; i < items.size(); ++i) {
            poll_item& it = items[i];
            if (it.sock || rc <= 0) continue;
            poll_events ev = poll_events::none;
            if (fds[i].revents & POLLIN) ev |= poll_events::pollin;
            if (fds[i].revents & POLLOUT) ev |= poll_events::pollout;
            if (fds[i].revents & (POLLERR | POLLHUP | POLLNVAL)) ev |= poll_events::pollerr;
            it.revents = ev;
            if (any(ev)) ++ready;
        }
        if (ready > 0) return ready;
        if (rc == 0 && wait_ms == 0 && !infinite && clock::now() >= deadline) return 0;
        drain = true;
    }
}

} // namespace mq
