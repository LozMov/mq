#pragma once

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <vector>

#include "core/pipe.hpp"
#include "socket/socket_base.hpp"

namespace mq::detail {

/// Pipes partitioned into [0, active_) believed ready and the parked rest,
/// with a round-robin cursor over the active part. A parked pipe returns to
/// the active part when its engine sends activate_read/activate_write.
class PipeSet {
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

    /// The current pipe if `ready(p)`; pipes that are not ready are parked and
    /// passed to `parked(p)` (which may terminate them). Null if none is ready.
    template <class Ready, class Parked>
    Pipe* next_active(Ready ready, Parked parked) {
        while (active_ > 0) {
            Pipe* p = pipes_[current_];
            if (ready(p)) return p;
            --active_;
            std::swap(pipes_[current_], pipes_[active_]);
            if (current_ >= active_) current_ = 0;
            parked(p);
        }
        return nullptr;
    }

    void advance() noexcept { current_ = (current_ + 1) % active_; }

private:
    std::size_t index_of(Pipe* p) const noexcept {
        return static_cast<std::size_t>(std::find(pipes_.begin(), pipes_.end(), p) - pipes_.begin());
    }

    std::vector<Pipe*> pipes_;
    std::size_t active_ = 0;
    std::size_t current_ = 0;
};

/// Fair-queues inbound messages over a set of pipes. A pipe that comes up
/// empty is parked until the engine sends activate_read. Multipart messages are
/// always read from one pipe (all their frames become visible atomically).
class FairQueue {
public:
    void attach(Pipe* p) { set_.attach(p); }
    void activated(Pipe* p) { set_.activated(p); }
    void terminated(Pipe* p) { set_.terminated(p); }

    /// Reads one frame. `from` (optional) receives the source pipe.
    bool recv(message& m, Pipe** from, SocketBase& owner) {
        Pipe* p = set_.next_active([&m](Pipe* q) { return q->sock_read(m); }, FinalizeIfGone{owner, more_});
        if (!p) return false;
        if (from) *from = p;
        more_ = m.more();
        if (!more_) set_.advance();
        return true;
    }

    bool has_in(SocketBase& owner) {
        return more_ || set_.next_active([](Pipe* q) { return q->sock_check_read(); }, FinalizeIfGone{owner, more_});
    }

private:
    /// A parked pipe whose engine is gone has been drained: drop it.
    struct FinalizeIfGone {
        SocketBase& owner;
        bool mid_message; // frames of one message are visible together
        void operator()(Pipe* p) const {
            assert(!mid_message);
            if (p->peer_gone) owner.finalize_pipe(p);
        }
    };

    PipeSet set_;
    bool more_ = false;
};

/// Round-robins outbound messages over writable pipes.
class LoadBalancer {
public:
    void attach(Pipe* p) { set_.attach(p); }
    void activated(Pipe* p) { set_.activated(p); }
    void terminated(Pipe* p) { set_.terminated(p); }

    /// Next writable pipe (HWM-checked, registering for activate_write), or null.
    Pipe* select() {
        Pipe* p = set_.next_active(writable, [](Pipe*) {});
        if (p) set_.advance();
        return p;
    }

    bool has_out() { return set_.next_active(writable, [](Pipe*) {}) != nullptr; }

private:
    static bool writable(Pipe* p) { return p->sock_check_write(true); }

    PipeSet set_;
};

} // namespace mq::detail
