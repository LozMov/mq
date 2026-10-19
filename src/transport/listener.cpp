#include "transport/listener.hpp"

#include <cerrno>
#include <sys/socket.h>
#include <unistd.h>

#include "core/context_impl.hpp"
#include "transport/tcp.hpp"

namespace mq::detail {

Listener::Listener(IoThread& io, std::uint64_t id, int fd, intrusive_ptr<Mailbox> sock_mbox,
                   const ConnectionOptions& opts)
    : IoObject(io, id), fd_(fd), sock_mbox_(std::move(sock_mbox)), opts_(opts) {}

Listener::~Listener() {
    if (fd_ >= 0) ::close(fd_);
}

void Listener::start() {
    handle_ = io_.reactor().add_fd(fd_, this);
    io_.reactor().set_pollin(handle_);
}

void Listener::terminate() {
    if (fd_ < 0) return;
    io_.reactor().rm_fd(handle_);
    ::close(fd_);
    fd_ = -1;
    io_.remove(id_);
}

void Listener::in_event() {
    for (int i = 0; i < 64 && fd_ >= 0; ++i) {
        const int s = ::accept4(fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (s < 0) return; // EAGAIN, or transient errors (EMFILE, ECONNABORTED, ...)
        tune_tcp_socket(s);
        IoThread& target = io_.context().choose_io_thread();
        if (&target == &io_) {
            Engine::create(io_, s, sock_mbox_, opts_, 0);
        } else {
            target.adjust_load(1); // account now so a burst of accepts spreads out
            target.post([&target, s, mb = sock_mbox_, opts = opts_]() mutable {
                target.adjust_load(-1);
                Engine::create(target, s, std::move(mb), opts, 0);
            });
        }
    }
}

} // namespace mq::detail
