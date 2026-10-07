#include "mq/socket.hpp"

#include "socket/pub_sub.hpp"
#include "socket/req_rep.hpp"
#include "socket/socket_base.hpp"

namespace mq {

namespace detail {
std::unique_ptr<SocketBase> SocketBase::create(std::shared_ptr<ContextImpl> ctx, socket_type type) {
    switch (type) {
    case socket_type::pub: return std::make_unique<Pub>(std::move(ctx));
    case socket_type::sub: return std::make_unique<Sub>(std::move(ctx));
    case socket_type::req: return std::make_unique<Req>(std::move(ctx));
    case socket_type::rep: return std::make_unique<Rep>(std::move(ctx));
    }
    throw_error(make_error_code(errc::not_supported), "mq::socket");
}
} // namespace detail

namespace {
template <class T>
result<T> fail(std::error_code ec) {
    return std::unexpected(ec);
}
} // namespace

socket::socket(context& ctx, socket_type type) {
    if (!ctx.impl()) throw_error(make_error_code(errc::terminated), "mq::socket");
    impl_ = detail::SocketBase::create(ctx.impl(), type);
}

socket::~socket() { close(); }

socket::socket(socket&& o) noexcept = default;

socket& socket::operator=(socket&& o) noexcept {
    if (this != &o) {
        close();
        impl_ = std::move(o.impl_);
    }
    return *this;
}

void socket::close() noexcept {
    if (impl_) {
        impl_->close();
        impl_.reset();
    }
}

socket_type socket::type() const noexcept { return impl_->type(); }

void socket::bind(std::string_view endpoint) {
    if (!impl_) throw_error(make_error_code(errc::closed), "mq::socket::bind");
    if (auto ec = impl_->bind(endpoint)) throw_error(ec, "mq::socket::bind");
}

void socket::connect(std::string_view endpoint) {
    if (!impl_) throw_error(make_error_code(errc::closed), "mq::socket::connect");
    if (auto ec = impl_->connect(endpoint)) throw_error(ec, "mq::socket::connect");
}

result<std::size_t> socket::send(message& msg, send_flags flags) {
    if (!impl_) return fail<std::size_t>(errc::closed);
    const std::size_t n = msg.size();
    if (auto ec = impl_->send(msg, flags)) return fail<std::size_t>(ec);
    return n;
}

result<std::size_t> socket::send(std::span<const std::byte> data, send_flags flags) {
    message m(data.data(), data.size());
    return send(m, flags);
}

result<std::size_t> socket::recv(message& msg, recv_flags flags) {
    if (!impl_) return fail<std::size_t>(errc::closed);
    if (auto ec = impl_->recv(msg, flags)) return fail<std::size_t>(ec);
    return msg.size();
}

result<message> socket::recv(recv_flags flags) {
    message m;
    if (auto r = recv(m, flags); !r) return std::unexpected(r.error());
    return m;
}

result<std::size_t> socket::send_multipart(std::span<message> parts, send_flags flags) {
    std::size_t total = 0;
    for (std::size_t i = 0; i < parts.size(); ++i) {
        const bool last = i + 1 == parts.size();
        auto r = send(parts[i], last ? flags : (flags | send_flags::sndmore));
        if (!r) return r;
        total += *r;
    }
    return total;
}

result<std::vector<message>> socket::recv_multipart(recv_flags flags) {
    std::vector<message> parts;
    for (;;) {
        message m;
        // Later frames of a message are already local: never block on them.
        auto r = recv(m, parts.empty() ? flags : recv_flags::dontwait);
        if (!r) return std::unexpected(r.error());
        const bool more = m.more();
        parts.push_back(std::move(m));
        if (!more) return parts;
    }
}

void socket::set_raw(option_id id, const void* data, std::size_t size) {
    if (!impl_) throw_error(make_error_code(errc::closed), "mq::socket::set");
    if (auto ec = impl_->set_option(id, data, size)) throw_error(ec, "mq::socket::set");
}

void socket::get_raw(option_id id, void* data, std::size_t size) const {
    if (!impl_) throw_error(make_error_code(errc::closed), "mq::socket::get");
    if (auto ec = impl_->get_option(id, data, size)) throw_error(ec, "mq::socket::get");
}

std::string socket::get_string(option_id id) const {
    if (!impl_) throw_error(make_error_code(errc::closed), "mq::socket::get");
    return impl_->get_string_option(id);
}

int socket::fd() const { return impl_ ? impl_->fd() : -1; }

poll_events socket::events() { return impl_ ? impl_->events(true) : poll_events::pollerr; }

} // namespace mq
