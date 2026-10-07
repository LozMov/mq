#include "zmtp/out_buffer.hpp"

#include <cassert>
#include <cerrno>
#include <cstring>
#include <sys/socket.h>

namespace mq::detail::zmtp {

unsigned char* OutBuffer::append_reserve(std::size_t n) {
    assert(n <= space());
    unsigned char* dst = buf_.get() + used_;
    if (!iov_.empty() && iov_.size() > iov_head_ &&
        static_cast<unsigned char*>(iov_.back().iov_base) + iov_.back().iov_len == dst) {
        iov_.back().iov_len += n;
    } else {
        iov_.push_back({dst, n});
    }
    used_ += n;
    pending_ += n;
    return dst;
}

void OutBuffer::append_copy(const void* p, std::size_t n) {
    if (n == 0) return;
    std::memcpy(append_reserve(n), p, n);
}

void OutBuffer::append_ref(message&& m) {
    const std::size_t n = m.size();
    if (n == 0) return;
    iov_.push_back({m.data(), n}); // heap body: address is stable across moves
    pending_ += n;
    held_.push_back(std::move(m));
}

ssize_t OutBuffer::send(int fd) {
    msghdr mh{};
    mh.msg_iov = iov_.data() + iov_head_;
    mh.msg_iovlen = iov_.size() - iov_head_;
    ssize_t n;
    do {
        n = ::sendmsg(fd, &mh, MSG_NOSIGNAL | MSG_DONTWAIT);
    } while (n < 0 && errno == EINTR);
    if (n <= 0) return n;

    auto left = static_cast<std::size_t>(n);
    pending_ -= left;
    while (left > 0) {
        iovec& v = iov_[iov_head_];
        if (left >= v.iov_len) {
            left -= v.iov_len;
            ++iov_head_;
        } else {
            v.iov_base = static_cast<unsigned char*>(v.iov_base) + left;
            v.iov_len -= left;
            left = 0;
        }
    }
    if (pending_ == 0) reset();
    return n;
}

void OutBuffer::reset() noexcept {
    used_ = 0;
    iov_.clear();
    iov_head_ = 0;
    held_.clear();
}

} // namespace mq::detail::zmtp
