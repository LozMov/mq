#include "core/signaler.hpp"

#include <cerrno>
#include <cstdint>
#include <poll.h>
#include <sys/eventfd.h>
#include <system_error>
#include <unistd.h>

namespace mq::detail {

Signaler::Signaler() : fd_(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)) {
    if (fd_ < 0) throw std::system_error(errno, std::system_category(), "eventfd");
}

Signaler::~Signaler() { ::close(fd_); }

void Signaler::send() noexcept {
    const std::uint64_t one = 1;
    for (;;) {
        ssize_t n = ::write(fd_, &one, sizeof(one));
        if (n == static_cast<ssize_t>(sizeof(one)) || errno != EINTR) return;
    }
}

bool Signaler::wait(int timeout_ms) noexcept {
    pollfd pfd{fd_, POLLIN, 0};
    for (;;) {
        int rc = ::poll(&pfd, 1, timeout_ms);
        if (rc > 0) return true;
        if (rc == 0) return false;
        if (errno != EINTR) return false;
    }
}

void Signaler::drain() noexcept {
    std::uint64_t v;
    while (::read(fd_, &v, sizeof(v)) < 0 && errno == EINTR) {
    }
}

} // namespace mq::detail
