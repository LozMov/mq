#pragma once

namespace mq::detail {

/// eventfd-based wakeup primitive.
class Signaler {
public:
    Signaler();
    ~Signaler();
    Signaler(const Signaler&) = delete;
    Signaler& operator=(const Signaler&) = delete;

    [[nodiscard]] int fd() const noexcept { return fd_; }
    void send() noexcept;
    /// Wait until signalled. timeout_ms < 0 = forever. Returns false on timeout.
    bool wait(int timeout_ms) noexcept;
    /// Reset the signal (non-blocking; harmless if not signalled).
    void drain() noexcept;

private:
    int fd_;
};

} // namespace mq::detail
