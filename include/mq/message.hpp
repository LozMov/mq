#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <new>
#include <span>
#include <string>
#include <string_view>
#include <utility>

namespace mq {

namespace detail {
struct msg_access;

/// Shared header of heap-backed message bodies. For "large" messages the body
/// directly follows the header in the same allocation; for zero-copy messages
/// the body is a user buffer released through `ffn`.
struct msg_content {
    std::atomic<std::uint32_t> refs;
    void (*ffn)(void* data, void* hint);
    void* hint;
};

/// Allocator for large message bodies: a per-thread pool that returns blocks
/// freed on other threads to their owner (src/util/msg_pool.cpp).
[[nodiscard]] void* alloc_body(std::size_t size) noexcept;
void free_body(void* p) noexcept;
} // namespace detail

/// A single message frame. 64 bytes (one cache line), move-only.
///
/// Representations:
///  - small (<= inline_capacity bytes): stored inline, no allocation;
///  - large: one pooled allocation holding a refcount header followed by the body;
///  - zero-copy: wraps a user buffer plus a free function;
///  - constant: non-owning view of static data.
///
/// Reference counting is only engaged after share(): an unshared message frees
/// its body without any atomic read-modify-write.
class message {
public:
    using free_fn = void(void* data, void* hint);
    static constexpr std::size_t inline_capacity = 56;

    message() noexcept { init_empty(); }

    /// Uninitialised body of `size` bytes.
    explicit message(std::size_t size) { init_size(size); }

    message(const void* data, std::size_t size) {
        init_size(size);
        if (size) std::memcpy(this->data(), data, size);
    }

    explicit message(std::string_view s) : message(s.data(), s.size()) {}
    explicit message(std::span<const std::byte> s) : message(s.data(), s.size()) {}

    /// Zero-copy: takes ownership of `data`, calls `ffn(data, hint)` when the
    /// last reference goes away (from whichever thread drops it).
    message(void* data, std::size_t size, free_fn* ffn, void* hint = nullptr) {
        auto* c = new detail::msg_content{{1}, ffn, hint};
        init_empty();
        type_ = type_zc;
        u_.l = {c, static_cast<unsigned char*>(data), size};
    }

    /// Non-owning view of data that must outlive every copy of the message.
    static message from_static(const void* data, std::size_t size) noexcept {
        message m;
        m.type_ = type_cmsg;
        m.u_.l = {nullptr, static_cast<unsigned char*>(const_cast<void*>(data)), size};
        return m;
    }

    message(message&& o) noexcept {
        std::memcpy(static_cast<void*>(this), static_cast<const void*>(&o), sizeof(message));
        o.init_empty();
    }

    message& operator=(message&& o) noexcept {
        if (this != &o) {
            release();
            std::memcpy(static_cast<void*>(this), static_cast<const void*>(&o), sizeof(message));
            o.init_empty();
        }
        return *this;
    }

    message(const message&) = delete;
    message& operator=(const message&) = delete;

    ~message() { release(); }

    [[nodiscard]] void* data() noexcept {
        return type_ == type_vsm ? static_cast<void*>(u_.vsm) : static_cast<void*>(u_.l.data);
    }
    [[nodiscard]] const void* data() const noexcept {
        return type_ == type_vsm ? static_cast<const void*>(u_.vsm)
                                 : static_cast<const void*>(u_.l.data);
    }
    [[nodiscard]] std::size_t size() const noexcept {
        return type_ == type_vsm ? vsm_size_ : u_.l.size;
    }
    [[nodiscard]] bool empty() const noexcept { return size() == 0; }

    [[nodiscard]] std::span<std::byte> bytes() noexcept {
        return {static_cast<std::byte*>(data()), size()};
    }
    [[nodiscard]] std::span<const std::byte> bytes() const noexcept {
        return {static_cast<const std::byte*>(data()), size()};
    }
    [[nodiscard]] std::string_view to_string_view() const noexcept {
        return {static_cast<const char*>(data()), size()};
    }
    [[nodiscard]] std::string to_string() const { return std::string(to_string_view()); }

    /// True if more frames of the same multipart message follow.
    [[nodiscard]] bool more() const noexcept { return (flags_ & flag_more) != 0; }
    void set_more(bool v) noexcept {
        flags_ = v ? static_cast<std::uint8_t>(flags_ | flag_more)
                   : static_cast<std::uint8_t>(flags_ & ~flag_more);
    }

    /// Another reference to the same body (refcounted for heap bodies, copied
    /// for inline ones). Cheap and thread-safe w.r.t. the other copies.
    [[nodiscard]] message share() {
        if (type_ == type_lmsg || type_ == type_zc) {
            add_refs(1);
            return shallow_copy();
        }
        return shallow_copy(); // inline or constant: bitwise copy is a full copy
    }

    /// Deep copy of the body.
    [[nodiscard]] message copy() const {
        message m(data(), size());
        m.flags_ = static_cast<std::uint8_t>(flags_ & public_flags_mask);
        return m;
    }

    /// Replace the body with an uninitialised one of `size` bytes.
    void rebuild(std::size_t size) {
        release();
        init_size(size);
    }

    friend bool operator==(const message& a, const message& b) noexcept {
        return a.size() == b.size() && (a.size() == 0 || std::memcmp(a.data(), b.data(), a.size()) == 0);
    }

private:
    friend struct detail::msg_access;

    enum : std::uint8_t { type_vsm = 0, type_lmsg = 1, type_zc = 2, type_cmsg = 3 };
    enum : std::uint8_t {
        flag_more = 1,
        flag_command = 2,
        flag_subscribe = 4,
        flag_cancel = 8,
        flag_shared = 16,
    };
    static constexpr std::uint8_t public_flags_mask = flag_more;

    void init_empty() noexcept {
        type_ = type_vsm;
        vsm_size_ = 0;
        flags_ = 0;
    }

    void init_size(std::size_t size) {
        if (size <= inline_capacity) {
            type_ = type_vsm;
            vsm_size_ = static_cast<std::uint8_t>(size);
            flags_ = 0;
            return;
        }
        if (size > SIZE_MAX - sizeof(detail::msg_content)) throw std::bad_alloc();
        void* mem = detail::alloc_body(sizeof(detail::msg_content) + size);
        if (!mem) throw std::bad_alloc();
        auto* c = new (mem) detail::msg_content{{1}, nullptr, nullptr};
        type_ = type_lmsg;
        vsm_size_ = 0;
        flags_ = 0;
        u_.l = {c, reinterpret_cast<unsigned char*>(c + 1), size};
    }

    void add_refs(std::uint32_t n) noexcept {
        if (!(flags_ & flag_shared)) flags_ |= flag_shared; // refs is still 1 here
        u_.l.content->refs.fetch_add(n, std::memory_order_relaxed);
    }

    [[nodiscard]] message shallow_copy() const noexcept {
        message m;
        std::memcpy(static_cast<void*>(&m), static_cast<const void*>(this), sizeof(message));
        return m;
    }

    void release() noexcept {
        if (type_ != type_lmsg && type_ != type_zc) return;
        detail::msg_content* c = u_.l.content;
        if ((flags_ & flag_shared) && c->refs.fetch_sub(1, std::memory_order_acq_rel) != 1) return;
        if (type_ == type_lmsg) {
            c->~msg_content();
            detail::free_body(c);
        } else {
            if (c->ffn) c->ffn(u_.l.data, c->hint);
            delete c;
        }
    }

    struct large_t {
        detail::msg_content* content;
        unsigned char* data;
        std::size_t size;
    };
    union {
        unsigned char vsm[inline_capacity];
        large_t l;
    } u_;
    std::uint8_t vsm_size_;
    std::uint8_t type_;
    std::uint8_t flags_;
    std::uint8_t reserved_[5]{};
};

static_assert(sizeof(message) == 64);

namespace detail {
/// Library-internal access to message flags and refcounting.
struct msg_access {
    static bool is_command(const message& m) noexcept { return m.flags_ & message::flag_command; }
    static bool is_subscribe(const message& m) noexcept { return m.flags_ & message::flag_subscribe; }
    static bool is_cancel(const message& m) noexcept { return m.flags_ & message::flag_cancel; }
    static bool is_heap(const message& m) noexcept {
        return m.type_ == message::type_lmsg || m.type_ == message::type_zc;
    }
    static bool is_inline(const message& m) noexcept { return m.type_ == message::type_vsm; }
    static void set_subscribe(message& m) noexcept { m.flags_ |= message::flag_subscribe; }
    static void set_command(message& m) noexcept { m.flags_ |= message::flag_command; }
    static void set_cancel(message& m) noexcept { m.flags_ |= message::flag_cancel; }
    /// Adds n references at once (one atomic op for an n-way fan-out). Follow
    /// with n calls to shallow_copy().
    static void add_refs(message& m, std::uint32_t n) noexcept {
        if (is_heap(m)) m.add_refs(n);
    }
    static message shallow_copy(const message& m) noexcept { return m.shallow_copy(); }
};
} // namespace detail

} // namespace mq
