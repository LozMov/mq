#pragma once

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <vector>

#include "core/pipe.hpp"
#include "socket/socket_base.hpp"

namespace mq::detail {

/// Fair-queues inbound messages over a set of pipes. Pipes [0, active_) are
/// believed to have data; a pipe that comes up empty is parked until the
/// engine sends activate_read. Multipart messages are always read from one
/// pipe (all their frames become visible atomically).
class FairQueue {
public:
    void attach(Pipe* p) {
        pipes_.push_back(p);
        std::swap(pipes_[active_], pipes_.back());
        ++active_;
    }

    void activated(Pipe* p) {
        const std::size_t i = index_of(p);
        if (i < active_ || i == pipes_.size()) return;
        std::swap(pipes_[i], pipes_[active_]);
        ++active_;
    }

    void terminated(Pipe* p) {
        std::size_t i = index_of(p);
        if (i == pipes_.size()) return;
        if (i < active_) {
            --active_;
            std::swap(pipes_[i], pipes_[active_]);
            i = active_;
            if (current_ >= active_) current_ = 0;
        }
        std::swap(pipes_[i], pipes_.back());
        pipes_.pop_back();
    }

    /// Reads one frame. `from` (optional) receives the source pipe.
    bool recv(message& m, Pipe** from, SocketBase& owner) {
        while (active_ > 0) {
            Pipe* p = pipes_[current_];
            if (p->sock_read(m)) {
                if (from) *from = p;
                more_ = m.more();
                if (!more_) current_ = (current_ + 1) % active_;
                return true;
            }
            assert(!more_);
            deactivate_current();
            if (p->peer_gone) owner.finalize_pipe(p);
        }
        return false;
    }

    bool has_in(SocketBase& owner) {
        if (more_) return true;
        while (active_ > 0) {
            Pipe* p = pipes_[current_];
            if (p->sock_check_read()) return true;
            deactivate_current();
            if (p->peer_gone) owner.finalize_pipe(p);
        }
        return false;
    }

    [[nodiscard]] std::size_t size() const noexcept { return pipes_.size(); }

private:
    void deactivate_current() noexcept {
        --active_;
        std::swap(pipes_[current_], pipes_[active_]);
        if (current_ >= active_) current_ = 0;
    }
    std::size_t index_of(Pipe* p) const noexcept {
        return static_cast<std::size_t>(std::find(pipes_.begin(), pipes_.end(), p) - pipes_.begin());
    }

    std::vector<Pipe*> pipes_;
    std::size_t active_ = 0;
    std::size_t current_ = 0;
    bool more_ = false;
};

/// Round-robins outbound messages over writable pipes.
class LoadBalancer {
public:
    void attach(Pipe* p) {
        pipes_.push_back(p);
        std::swap(pipes_[active_], pipes_.back());
        ++active_;
    }

    void activated(Pipe* p) {
        const std::size_t i = index_of(p);
        if (i < active_ || i == pipes_.size()) return;
        std::swap(pipes_[i], pipes_[active_]);
        ++active_;
    }

    void terminated(Pipe* p) {
        std::size_t i = index_of(p);
        if (i == pipes_.size()) return;
        if (i < active_) {
            --active_;
            std::swap(pipes_[i], pipes_[active_]);
            i = active_;
            if (current_ >= active_) current_ = 0;
        }
        std::swap(pipes_[i], pipes_.back());
        pipes_.pop_back();
    }

    /// Next writable pipe (HWM-checked, registering for activate_write), or null.
    Pipe* select() {
        while (active_ > 0) {
            Pipe* p = pipes_[current_];
            if (p->sock_check_write(true)) {
                current_ = (current_ + 1) % active_;
                return p;
            }
            --active_;
            std::swap(pipes_[current_], pipes_[active_]);
            if (current_ >= active_) current_ = 0;
        }
        return nullptr;
    }

    bool has_out() {
        while (active_ > 0) {
            if (pipes_[current_]->sock_check_write(true)) return true;
            --active_;
            std::swap(pipes_[current_], pipes_[active_]);
            if (current_ >= active_) current_ = 0;
        }
        return false;
    }

private:
    std::size_t index_of(Pipe* p) const noexcept {
        return static_cast<std::size_t>(std::find(pipes_.begin(), pipes_.end(), p) - pipes_.begin());
    }

    std::vector<Pipe*> pipes_;
    std::size_t active_ = 0;
    std::size_t current_ = 0;
};

} // namespace mq::detail
