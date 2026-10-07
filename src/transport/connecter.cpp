#include "transport/connecter.hpp"

#include <algorithm>
#include <cerrno>
#include <sys/socket.h>
#include <unistd.h>

#include "transport/tcp.hpp"

namespace mq::detail {

Connecter::Connecter(IoThread& io, std::uint64_t id, const TcpAddress& addr, intrusive_ptr<Mailbox> sock_mbox,
                     const EngineOptions& opts, int reconnect_ivl, int reconnect_ivl_max)
    : IoObject(io, id), addr_(addr), sock_mbox_(std::move(sock_mbox)), opts_(opts),
      reconnect_ivl_(reconnect_ivl), reconnect_ivl_max_(reconnect_ivl_max), current_ivl_(reconnect_ivl) {}

Connecter::~Connecter() {
    if (fd_ >= 0) ::close(fd_);
}

void Connecter::start() { start_connecting(); }

void Connecter::terminate() {
    if (terminated_) return;
    terminated_ = true;
    if (timer_armed_) io_.reactor().cancel_timer(this, reconnect_timer);
    timer_armed_ = false;
    close_fd();
    io_.remove(id_);
}

void Connecter::close_fd() {
    if (fd_ < 0) return;
    if (handle_) io_.reactor().rm_fd(handle_);
    handle_ = nullptr;
    ::close(fd_);
    fd_ = -1;
}

void Connecter::start_connecting() {
    fd_ = ::socket(addr_.family(), SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd_ < 0) {
        schedule_reconnect();
        return;
    }
    int rc;
    do {
        rc = ::connect(fd_, addr_.sa(), addr_.len);
    } while (rc < 0 && errno == EINTR);
    if (rc == 0) {
        connected();
        return;
    }
    if (errno != EINPROGRESS) {
        close_fd();
        schedule_reconnect();
        return;
    }
    handle_ = io_.reactor().add_fd(fd_, this);
    io_.reactor().set_pollout(handle_);
}

void Connecter::out_event() {
    if (fd_ < 0) return;
    int err = 0;
    socklen_t len = sizeof(err);
    if (::getsockopt(fd_, SOL_SOCKET, SO_ERROR, &err, &len) < 0) err = errno;
    io_.reactor().rm_fd(handle_);
    handle_ = nullptr;
    if (err != 0) {
        ::close(fd_);
        fd_ = -1;
        schedule_reconnect();
        return;
    }
    connected();
}

void Connecter::connected() {
    if (handle_) {
        io_.reactor().rm_fd(handle_);
        handle_ = nullptr;
    }
    const int s = std::exchange(fd_, -1);
    tune_tcp_socket(s);
    Engine::create(io_, s, sock_mbox_, opts_, id_);
}

void Connecter::engine_closed(bool was_connected) {
    if (terminated_) return;
    if (was_connected) current_ivl_ = reconnect_ivl_; // reset backoff after a successful session
    schedule_reconnect();
}

void Connecter::schedule_reconnect() {
    if (terminated_ || timer_armed_) return;
    if (reconnect_ivl_ < 0) return; // reconnection disabled
    io_.reactor().add_timer(current_ivl_, this, reconnect_timer);
    timer_armed_ = true;
    if (reconnect_ivl_max_ > 0) current_ivl_ = std::min(current_ivl_ * 2, reconnect_ivl_max_);
}

void Connecter::timer_event(int) {
    timer_armed_ = false;
    if (!terminated_) start_connecting();
}

} // namespace mq::detail
