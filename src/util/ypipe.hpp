#pragma once

// Port of libzmq's ypipe_t: a lock-free single-producer/single-consumer pipe.
//
//  - write(v, incomplete) appends an item; items stay invisible to the reader
//    until a complete item is written and flush() is called. This makes
//    multipart messages appear atomically.
//  - flush() publishes all complete items. It returns false iff the reader had
//    gone to sleep (found the pipe empty) -- the caller must then wake it.
//  - read() pops one item; when the pipe is empty it atomically marks the
//    reader as asleep so the next flush() reports it.
//
// The single shared word is `c_`: it points to the end of the published
// region, or is null while the reader is asleep. The writer's CAS/store
// (release) publishes the plain slot writes; the reader's CAS (acquire)
// observes them.

#include <atomic>
#include <cassert>
#include <new>
#include <utility>

#include "util/yqueue.hpp"

namespace mq::detail {

template <class T, int N>
class ypipe {
public:
    ypipe() {
        queue_.push(); // the "back" slot is always the next one to construct
        r_ = w_ = f_ = queue_.back();
        c_.store(queue_.back(), std::memory_order_relaxed);
    }

    ~ypipe() {
        // Destroy every constructed element, flushed or not.
        T* end = queue_.back();
        while (queue_.front() != end) {
            queue_.front()->~T();
            queue_.pop();
        }
    }

    ypipe(const ypipe&) = delete;
    ypipe& operator=(const ypipe&) = delete;

    // ---- writer side ------------------------------------------------------

    void write(T&& value, bool incomplete) {
        ::new (static_cast<void*>(queue_.back())) T(std::move(value));
        queue_.push();
        if (!incomplete) f_ = queue_.back();
    }

    /// Pops the last *incomplete* (unflushed, not yet terminated) item.
    bool unwrite(T& out) {
        if (f_ == queue_.back()) return false;
        queue_.unpush();
        T* p = queue_.back();
        out = std::move(*p);
        p->~T();
        return true;
    }

    /// Returns false if the reader is asleep and must be signalled.
    bool flush() {
        if (w_ == f_) return true;
        T* expected = w_;
        if (!c_.compare_exchange_strong(expected, f_, std::memory_order_acq_rel,
                                        std::memory_order_acquire)) {
            // c_ was null: the reader is asleep. No race here because the reader
            // never touches c_ while asleep.
            c_.store(f_, std::memory_order_release);
            w_ = f_;
            return false;
        }
        w_ = f_;
        return true;
    }

    // ---- reader side ------------------------------------------------------

    /// True if an item can be read. If not, the reader is now marked asleep.
    bool check_read() {
        if (queue_.front() != r_ && r_) return true;
        // Prefetch: c_ = (c_ == front) ? null : c_, r_ = old c_.
        T* expected = queue_.front();
        c_.compare_exchange_strong(expected, nullptr, std::memory_order_acq_rel,
                                   std::memory_order_acquire);
        r_ = expected;
        return !(r_ == queue_.front() || r_ == nullptr);
    }

    bool read(T& out) {
        if (!check_read()) return false;
        T* p = queue_.front();
        out = std::move(*p);
        p->~T();
        queue_.pop();
        return true;
    }

    /// Peek at the next readable item (check_read() must have returned true).
    T& front() noexcept { return *queue_.front(); }

private:
    yqueue<T, N> queue_;
    T* w_; // writer: first un-flushed item
    T* r_; // reader: first un-prefetched item
    T* f_; // writer: first item to be flushed in the future
    alignas(64) std::atomic<T*> c_;
};

} // namespace mq::detail
