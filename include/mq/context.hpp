#pragma once

#include <memory>

namespace mq {

namespace detail {
class ContextImpl;
}

struct context_options {
    /// Number of I/O threads (each runs its own epoll reactor).
    int io_threads = 1;
    /// Optional CPU to pin I/O thread i to: cpu_affinity_base + i (-1 = no pinning).
    int cpu_affinity_base = -1;
};

/// Owns the I/O thread pool. Destroying the context makes every blocking call on
/// its sockets return errc::terminated; the I/O threads are joined once the last
/// socket is closed as well.
class context {
public:
    explicit context(int io_threads = 1);
    explicit context(const context_options& opts);
    ~context();

    context(context&&) noexcept = default;
    context& operator=(context&&) noexcept = default;
    context(const context&) = delete;
    context& operator=(const context&) = delete;

    /// Interrupt all blocking operations on sockets of this context.
    void shutdown();

    [[nodiscard]] const std::shared_ptr<detail::ContextImpl>& impl() const noexcept { return impl_; }

private:
    std::shared_ptr<detail::ContextImpl> impl_;
};

} // namespace mq
