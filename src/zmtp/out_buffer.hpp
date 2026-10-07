#pragma once

#include <cstddef>
#include <memory>
#include <sys/types.h>
#include <sys/uio.h>
#include <vector>

#include "mq/message.hpp"

namespace mq::detail::zmtp {

/// Outgoing byte stream for one connection, sent with sendmsg().
///
/// Small pieces (headers, small bodies) are copied into one contiguous staging
/// buffer, so many frames go out in a single syscall. Large bodies are not
/// copied: the message is kept alive and referenced by its own iovec.
class OutBuffer {
public:
    static constexpr std::size_t capacity = 64 * 1024;
    static constexpr std::size_t max_iov = 256;

    OutBuffer() : buf_(std::make_unique<unsigned char[]>(capacity)) { iov_.reserve(max_iov + 4); }

    [[nodiscard]] bool empty() const noexcept { return pending_ == 0; }
    [[nodiscard]] std::size_t pending() const noexcept { return pending_; }
    [[nodiscard]] std::size_t space() const noexcept { return capacity - used_; }
    [[nodiscard]] bool iov_full() const noexcept { return iov_.size() >= max_iov; }

    /// Copies n bytes (n <= space()).
    void append_copy(const void* p, std::size_t n);
    /// Pointer to reserve n bytes for in-place writing (n <= space()).
    unsigned char* append_reserve(std::size_t n);
    /// References a heap-backed body without copying (message kept alive).
    void append_ref(message&& m);

    /// One sendmsg(). Returns bytes written, or -1 with errno set.
    ssize_t send(int fd);

private:
    void reset() noexcept;

    std::unique_ptr<unsigned char[]> buf_;
    std::size_t used_ = 0;
    std::vector<iovec> iov_;
    std::size_t iov_head_ = 0;
    std::vector<message> held_;
    std::size_t pending_ = 0;
};

} // namespace mq::detail::zmtp
