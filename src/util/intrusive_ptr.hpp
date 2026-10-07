#pragma once

#include <atomic>
#include <cstdint>
#include <utility>

namespace mq::detail {

/// Base for objects with an embedded atomic refcount.
class RefCounted {
public:
    RefCounted() = default;
    RefCounted(const RefCounted&) = delete;
    RefCounted& operator=(const RefCounted&) = delete;

    void add_ref() const noexcept { refs_.fetch_add(1, std::memory_order_relaxed); }
    /// Returns true if this dropped the last reference.
    bool release_ref() const noexcept { return refs_.fetch_sub(1, std::memory_order_acq_rel) == 1; }

protected:
    ~RefCounted() = default;

private:
    mutable std::atomic<std::uint32_t> refs_{0};
};

// Customisation points found by ADL. Types that are only forward-declared at
// the point of use (e.g. Pipe inside Command) provide non-template overloads.
template <class T>
void intrusive_ptr_add_ref(T* p) noexcept {
    p->add_ref();
}
template <class T>
void intrusive_ptr_release(T* p) noexcept {
    if (p->release_ref()) delete p;
}

template <class T>
class intrusive_ptr {
public:
    intrusive_ptr() noexcept = default;
    intrusive_ptr(std::nullptr_t) noexcept {}
    explicit intrusive_ptr(T* p) noexcept : p_(p) {
        if (p_) intrusive_ptr_add_ref(p_);
    }
    intrusive_ptr(const intrusive_ptr& o) noexcept : p_(o.p_) {
        if (p_) intrusive_ptr_add_ref(p_);
    }
    intrusive_ptr(intrusive_ptr&& o) noexcept : p_(std::exchange(o.p_, nullptr)) {}
    ~intrusive_ptr() { reset(); }

    intrusive_ptr& operator=(const intrusive_ptr& o) noexcept {
        intrusive_ptr(o).swap(*this);
        return *this;
    }
    intrusive_ptr& operator=(intrusive_ptr&& o) noexcept {
        intrusive_ptr(std::move(o)).swap(*this);
        return *this;
    }

    void reset() noexcept {
        if (T* p = std::exchange(p_, nullptr)) intrusive_ptr_release(p);
    }
    void swap(intrusive_ptr& o) noexcept { std::swap(p_, o.p_); }

    T* get() const noexcept { return p_; }
    T* operator->() const noexcept { return p_; }
    T& operator*() const noexcept { return *p_; }
    explicit operator bool() const noexcept { return p_ != nullptr; }
    friend bool operator==(const intrusive_ptr& a, const intrusive_ptr& b) noexcept { return a.p_ == b.p_; }

private:
    T* p_ = nullptr;
};

template <class T, class... Args>
intrusive_ptr<T> make_intrusive(Args&&... args) {
    return intrusive_ptr<T>(new T(std::forward<Args>(args)...));
}

} // namespace mq::detail
