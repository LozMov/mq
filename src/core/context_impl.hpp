#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <unordered_set>
#include <vector>

#include "core/io_thread.hpp"
#include "core/mailbox.hpp"
#include "mq/context.hpp"

namespace mq::detail {

class ContextImpl {
public:
    explicit ContextImpl(const context_options& opts);
    ~ContextImpl();
    ContextImpl(const ContextImpl&) = delete;
    ContextImpl& operator=(const ContextImpl&) = delete;

    /// Least-loaded I/O thread.
    IoThread& choose_io_thread();

    /// Returns false if the context is already shut down.
    bool register_socket(Mailbox* mb);
    void unregister_socket(Mailbox* mb);

    /// Wake every socket with a stop command (blocking calls return errc::terminated).
    void shutdown();
    [[nodiscard]] bool is_shutdown() const noexcept { return shutdown_.load(std::memory_order_acquire); }

private:
    std::vector<std::unique_ptr<IoThread>> io_threads_;
    std::mutex sockets_mutex_;
    std::unordered_set<Mailbox*> sockets_;
    std::atomic<bool> shutdown_{false};
};

} // namespace mq::detail
