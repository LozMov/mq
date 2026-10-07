#pragma once

#include <atomic>
#include <mutex>

#include "core/command.hpp"
#include "core/signaler.hpp"
#include "util/intrusive_ptr.hpp"
#include "util/ypipe.hpp"

namespace mq::detail {

/// Multi-producer / single-consumer command queue with an eventfd wakeup.
///
/// Producers serialise on a mutex and push into a ypipe; the eventfd is only
/// written when the consumer went to sleep (ypipe::flush() == false). An
/// additional atomic flag lets the consumer poll for commands without a
/// syscall: try_recv() only touches the eventfd if the flag says a signal was
/// sent. Spurious wakeups (stale eventfd counts) are tolerated everywhere.
class Mailbox : public RefCounted {
public:
    Mailbox();
    ~Mailbox();

    /// Returns false (and drops the command) if the mailbox is closed.
    bool send(Command&& cmd);

    /// timeout_ms: 0 = poll without blocking, < 0 = forever.
    bool recv(Command& cmd, int timeout_ms);

    /// Called when fd() was reported readable by an external poller.
    void on_fd_ready() noexcept;

    /// Stop accepting commands; pending commands are left for drain().
    void close();
    /// Read the next pending command regardless of signalling (used after close()).
    bool drain(Command& cmd);

    [[nodiscard]] int fd() const noexcept { return signaler_.fd(); }

private:
    ypipe<Command, 16> cpipe_;
    std::mutex sync_;
    bool closed_ = false;           // guarded by sync_
    alignas(64) std::atomic<bool> signaled_{false};
    alignas(64) bool active_ = false; // consumer-only
    Signaler signaler_;
};

} // namespace mq::detail
