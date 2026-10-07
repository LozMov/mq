#pragma once

#include <chrono>
#include <cstddef>
#include <expected>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "mq/context.hpp"
#include "mq/error.hpp"
#include "mq/flags.hpp"
#include "mq/message.hpp"
#include "mq/options.hpp"
#include "mq/socket_type.hpp"

namespace mq {

namespace detail {
class SocketBase;
}

template <class T>
using result = std::expected<T, std::error_code>;

/// A messaging socket. Not thread-safe: use one socket from one thread at a time
/// (moving it to another thread with proper synchronisation is fine).
class socket {
public:
    socket() noexcept = default;
    socket(context& ctx, socket_type type);
    ~socket();

    socket(socket&& o) noexcept;
    socket& operator=(socket&& o) noexcept;
    socket(const socket&) = delete;
    socket& operator=(const socket&) = delete;

    /// Throws mq::error on failure.
    void bind(std::string_view endpoint);
    void connect(std::string_view endpoint);
    void close() noexcept;

    [[nodiscard]] explicit operator bool() const noexcept { return impl_ != nullptr; }
    [[nodiscard]] socket_type type() const noexcept;

    /// Send one frame. On success `msg` is left empty; on failure it is untouched.
    result<std::size_t> send(message& msg, send_flags flags = send_flags::none);
    result<std::size_t> send(message&& msg, send_flags flags = send_flags::none) { return send(msg, flags); }
    result<std::size_t> send(std::span<const std::byte> data, send_flags flags = send_flags::none);
    result<std::size_t> send(std::string_view data, send_flags flags = send_flags::none) {
        return send(std::as_bytes(std::span(data)), flags);
    }

    /// Receive one frame into `msg` (previous contents are released).
    result<std::size_t> recv(message& msg, recv_flags flags = recv_flags::none);
    result<message> recv(recv_flags flags = recv_flags::none);

    /// Multipart helpers.
    result<std::size_t> send_multipart(std::span<message> parts, send_flags flags = send_flags::none);
    result<std::vector<message>> recv_multipart(recv_flags flags = recv_flags::none);

    template <class Tag>
    void set(Tag tag, typename Tag::value_type value) {
        if constexpr (std::is_same_v<typename Tag::value_type, std::string_view>)
            set_raw(tag.id, value.data(), value.size());
        else
            set_raw(tag.id, &value, sizeof(value));
    }

    template <class Tag>
    [[nodiscard]] typename Tag::value_type get(Tag tag) const {
        if constexpr (std::is_same_v<typename Tag::value_type, std::string>) {
            return get_string(tag.id);
        } else {
            typename Tag::value_type v{};
            get_raw(tag.id, &v, sizeof(v));
            return v;
        }
    }

    /// File descriptor that becomes readable when events() may have changed
    /// (ZMQ_FD semantics). Integrate with an external reactor, then call events().
    [[nodiscard]] int fd() const;
    /// Process pending internal commands and report readiness (ZMQ_EVENTS).
    [[nodiscard]] poll_events events();

    [[nodiscard]] detail::SocketBase* impl() const noexcept { return impl_.get(); }

private:
    void set_raw(option_id id, const void* data, std::size_t size);
    void get_raw(option_id id, void* data, std::size_t size) const;
    std::string get_string(option_id id) const;

    std::unique_ptr<detail::SocketBase> impl_;
};

} // namespace mq
