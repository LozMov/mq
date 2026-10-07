#include "core/mailbox.hpp"

#include <cassert>
#include <chrono>

namespace mq::detail {

Mailbox::Mailbox() {
    // Put the reader to sleep so that the very first command signals.
    [[maybe_unused]] const bool ok = cpipe_.check_read();
    assert(!ok);
}

Mailbox::~Mailbox() = default;

bool Mailbox::send(Command&& cmd) {
    bool ok;
    {
        std::lock_guard lk(sync_);
        if (closed_) return false;
        cpipe_.write(std::move(cmd), false);
        ok = cpipe_.flush();
    }
    if (!ok) {
        signaled_.store(true, std::memory_order_release);
        signaler_.send();
    }
    return true;
}

void Mailbox::on_fd_ready() noexcept {
    signaled_.store(false, std::memory_order_relaxed);
    signaler_.drain();
    active_ = true;
}

bool Mailbox::recv(Command& cmd, int timeout_ms) {
    using clock = std::chrono::steady_clock;
    const auto deadline = timeout_ms > 0 ? clock::now() + std::chrono::milliseconds(timeout_ms)
                                         : clock::time_point{};
    for (;;) {
        if (active_) {
            if (cpipe_.read(cmd)) return true;
            active_ = false; // reader is now asleep in cpipe_
        }
        if (signaled_.exchange(false, std::memory_order_acquire)) {
            signaler_.drain();
            active_ = true;
            continue;
        }
        if (timeout_ms == 0) return false;

        int wait_ms = -1;
        if (timeout_ms > 0) {
            auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - clock::now());
            if (left.count() <= 0) return false;
            wait_ms = static_cast<int>(left.count());
        }
        if (!signaler_.wait(wait_ms)) {
            if (timeout_ms > 0 && clock::now() >= deadline) return false;
            continue;
        }
        on_fd_ready();
    }
}

void Mailbox::close() {
    std::lock_guard lk(sync_);
    closed_ = true;
}

bool Mailbox::drain(Command& cmd) {
    // After close() no writer can be active; force a full re-check.
    return cpipe_.read(cmd);
}

} // namespace mq::detail
