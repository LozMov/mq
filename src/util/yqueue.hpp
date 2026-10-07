#pragma once

// Port of libzmq's yqueue_t: an unbounded queue built from chunks of N slots.
// One thread pushes (back), one thread pops (front). The queue itself does no
// synchronisation except for recycling one spare chunk through an atomic; the
// enclosing ypipe publishes the push/pop boundaries.
//
// Slots are raw storage: the owner constructs into back() before push() and
// destroys front() before pop().

#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <new>

namespace mq::detail {

template <class T, int N>
class yqueue {
    static_assert(N > 1);

    struct chunk {
        alignas(T) unsigned char storage[sizeof(T) * N];
        chunk* prev;
        chunk* next;
        T* slot(int i) noexcept { return std::launder(reinterpret_cast<T*>(storage) + i); }
    };

public:
    yqueue() {
        begin_chunk_ = allocate_chunk();
        begin_pos_ = 0;
        back_chunk_ = nullptr;
        back_pos_ = 0;
        end_chunk_ = begin_chunk_;
        end_pos_ = 0;
    }

    ~yqueue() {
        for (;;) {
            if (begin_chunk_ == end_chunk_) {
                std::free(begin_chunk_);
                break;
            }
            chunk* o = begin_chunk_;
            begin_chunk_ = begin_chunk_->next;
            std::free(o);
        }
        std::free(spare_chunk_.exchange(nullptr, std::memory_order_acq_rel));
    }

    yqueue(const yqueue&) = delete;
    yqueue& operator=(const yqueue&) = delete;

    T* front() noexcept { return begin_chunk_->slot(begin_pos_); }
    T* back() noexcept { return back_chunk_->slot(back_pos_); }

    void push() {
        back_chunk_ = end_chunk_;
        back_pos_ = end_pos_;
        if (++end_pos_ != N) return;

        chunk* sc = spare_chunk_.exchange(nullptr, std::memory_order_acq_rel);
        if (sc) {
            end_chunk_->next = sc;
            sc->prev = end_chunk_;
        } else {
            end_chunk_->next = allocate_chunk();
            end_chunk_->next->prev = end_chunk_;
        }
        end_chunk_ = end_chunk_->next;
        end_pos_ = 0;
    }

    /// Removes the element at back(); the caller must have moved/destroyed it.
    /// Must not be used on elements the reader might already see.
    void unpush() noexcept {
        if (back_pos_)
            --back_pos_;
        else {
            back_pos_ = N - 1;
            back_chunk_ = back_chunk_->prev;
        }
        if (end_pos_)
            --end_pos_;
        else {
            end_pos_ = N - 1;
            end_chunk_ = end_chunk_->prev;
            std::free(end_chunk_->next);
            end_chunk_->next = nullptr;
        }
    }

    void pop() noexcept {
        if (++begin_pos_ == N) {
            chunk* o = begin_chunk_;
            begin_chunk_ = begin_chunk_->next;
            begin_chunk_->prev = nullptr;
            begin_pos_ = 0;
            // Keep the most recently freed chunk around for reuse by the writer.
            std::free(spare_chunk_.exchange(o, std::memory_order_acq_rel));
        }
    }

private:
    static chunk* allocate_chunk() {
        void* p = std::malloc(sizeof(chunk));
        if (!p) throw std::bad_alloc();
        return static_cast<chunk*>(p);
    }

    chunk* begin_chunk_;
    int begin_pos_;
    chunk* back_chunk_;
    int back_pos_;
    chunk* end_chunk_;
    int end_pos_;
    std::atomic<chunk*> spare_chunk_{nullptr};
};

} // namespace mq::detail
