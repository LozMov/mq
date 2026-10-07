#include "core/reactor.hpp"

#include <array>
#include <cerrno>
#include <sys/epoll.h>
#include <system_error>
#include <unistd.h>

namespace mq::detail {

struct Reactor::Entry {
    int fd;
    std::uint32_t events;
    IoHandler* handler;
    bool retired;
};

Reactor::Reactor() : epfd_(::epoll_create1(EPOLL_CLOEXEC)) {
    if (epfd_ < 0) throw std::system_error(errno, std::system_category(), "epoll_create1");
}

Reactor::~Reactor() {
    for (Entry* e : retired_) delete e;
    ::close(epfd_);
}

Reactor::handle_t Reactor::add_fd(int fd, IoHandler* h) {
    auto* e = new Entry{fd, 0, h, false};
    epoll_event ev{};
    ev.events = 0;
    ev.data.ptr = e;
    if (::epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
        delete e;
        throw std::system_error(errno, std::system_category(), "epoll_ctl(ADD)");
    }
    return e;
}

void Reactor::rm_fd(handle_t e) {
    ::epoll_ctl(epfd_, EPOLL_CTL_DEL, e->fd, nullptr);
    e->retired = true;
    retired_.push_back(e);
}

void Reactor::update(Entry* e) {
    epoll_event ev{};
    ev.events = e->events;
    ev.data.ptr = e;
    ::epoll_ctl(epfd_, EPOLL_CTL_MOD, e->fd, &ev);
}

void Reactor::set_pollin(handle_t e) {
    if (e->events & EPOLLIN) return;
    e->events |= EPOLLIN;
    update(e);
}
void Reactor::reset_pollin(handle_t e) {
    if (!(e->events & EPOLLIN)) return;
    e->events &= ~static_cast<std::uint32_t>(EPOLLIN);
    update(e);
}
void Reactor::set_pollout(handle_t e) {
    if (e->events & EPOLLOUT) return;
    e->events |= EPOLLOUT;
    update(e);
}
void Reactor::reset_pollout(handle_t e) {
    if (!(e->events & EPOLLOUT)) return;
    e->events &= ~static_cast<std::uint32_t>(EPOLLOUT);
    update(e);
}

void Reactor::add_timer(int timeout_ms, IoHandler* h, int id) {
    timers_.emplace(std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms), Timer{h, id});
}

void Reactor::cancel_timer(IoHandler* h, int id) {
    for (auto it = timers_.begin(); it != timers_.end(); ++it) {
        if (it->second.handler == h && it->second.id == id) {
            timers_.erase(it);
            return;
        }
    }
}

int Reactor::execute_timers() {
    if (timers_.empty()) return -1;
    const auto now = std::chrono::steady_clock::now();
    while (!timers_.empty()) {
        auto it = timers_.begin();
        if (it->first > now) {
            auto ms = std::chrono::ceil<std::chrono::milliseconds>(it->first - now).count();
            return static_cast<int>(ms);
        }
        Timer t = it->second;
        timers_.erase(it);
        t.handler->timer_event(t.id);
    }
    return -1;
}

void Reactor::run_once(int max_wait_ms) {
    int timeout = execute_timers();
    if (max_wait_ms >= 0 && (timeout < 0 || timeout > max_wait_ms)) timeout = max_wait_ms;

    std::array<epoll_event, 256> events;
    int n = ::epoll_wait(epfd_, events.data(), static_cast<int>(events.size()), timeout);
    if (n < 0) {
        if (errno == EINTR) return;
        throw std::system_error(errno, std::system_category(), "epoll_wait");
    }
    for (int i = 0; i < n; ++i) {
        auto* e = static_cast<Entry*>(events[static_cast<std::size_t>(i)].data.ptr);
        const std::uint32_t ev = events[static_cast<std::size_t>(i)].events;
        if (e->retired) continue;
        if (ev & (EPOLLERR | EPOLLHUP)) {
            e->handler->error_event();
            continue;
        }
        if (ev & EPOLLOUT) e->handler->out_event();
        if (e->retired) continue;
        if (ev & EPOLLIN) e->handler->in_event();
    }
    for (Entry* e : retired_) delete e;
    retired_.clear();
}

} // namespace mq::detail
