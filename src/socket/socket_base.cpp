#include "socket/socket_base.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include "mq/error.hpp"
#include "transport/address.hpp"
#include "transport/connecter.hpp"
#include "transport/listener.hpp"

namespace mq::detail {

namespace {
std::error_code sys_error(int e) { return {e, std::system_category()}; }

/// Remaining milliseconds until `deadline`, for a timeout option (-1 = forever).
class Deadline {
public:
    explicit Deadline(int timeout_ms)
        : infinite_(timeout_ms < 0),
          at_(std::chrono::steady_clock::now() + std::chrono::milliseconds(std::max(timeout_ms, 0))) {}
    /// -1 forever, 0 expired, otherwise ms left.
    [[nodiscard]] int remaining() const {
        if (infinite_) return -1;
        auto left = std::chrono::ceil<std::chrono::milliseconds>(at_ - std::chrono::steady_clock::now()).count();
        return left > 0 ? static_cast<int>(left) : 0;
    }

private:
    bool infinite_;
    std::chrono::steady_clock::time_point at_;
};
} // namespace

SocketBase::SocketBase(std::shared_ptr<ContextImpl> ctx, socket_type type)
    : ctx_(std::move(ctx)), mbox_(make_intrusive<Mailbox>()), type_(type) {
    if (!ctx_->register_socket(mbox_.get())) throw_error(make_error_code(errc::terminated), "mq::socket");
}

SocketBase::~SocketBase() { close(); }

EngineOptions SocketBase::engine_options() const {
    EngineOptions e;
    e.type = type_;
    e.sndhwm = opts_.sndhwm;
    e.rcvhwm = opts_.rcvhwm;
    e.handshake_ivl = opts_.handshake_ivl;
    e.maxmsgsize = opts_.maxmsgsize;
    e.zmtp_minor = opts_.zmtp_minor;
    e.subscriptions = subscription_set();
    return e;
}

// ------------------------------------------------------------------ setup

std::error_code SocketBase::bind(std::string_view endpoint) {
    if (closed_) return errc::closed;
    if (ctx_terminated_) return errc::terminated;
    auto addr = parse_tcp_endpoint(endpoint, true);
    if (!addr) return addr.error();

    const int fd = ::socket(addr->family(), SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) return sys_error(errno);
    int one = 1;
    ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    if (::bind(fd, addr->sa(), addr->len) < 0 || ::listen(fd, 128) < 0) {
        const int e = errno;
        ::close(fd);
        return sys_error(e);
    }
    sockaddr_storage bound{};
    socklen_t blen = sizeof(bound);
    ::getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &blen);
    opts_.last_endpoint = format_tcp_endpoint(reinterpret_cast<const sockaddr*>(&bound));

    IoThread& io = ctx_->choose_io_thread();
    const auto id = next_object_id();
    owned_.push_back({&io, id});
    io.post([&io, id, fd, mb = mbox_, eo = engine_options()]() mutable {
        auto l = std::make_unique<Listener>(io, id, fd, std::move(mb), eo);
        Listener* raw = l.get();
        io.add(std::move(l));
        raw->start();
    });
    return {};
}

std::error_code SocketBase::connect(std::string_view endpoint) {
    if (closed_) return errc::closed;
    if (ctx_terminated_) return errc::terminated;
    auto addr = parse_tcp_endpoint(endpoint, false);
    if (!addr) return addr.error();
    opts_.last_endpoint = std::string(endpoint);

    IoThread& io = ctx_->choose_io_thread();
    const auto id = next_object_id();
    owned_.push_back({&io, id});
    io.post([&io, id, a = *addr, mb = mbox_, eo = engine_options(), ivl = opts_.reconnect_ivl,
             ivl_max = opts_.reconnect_ivl_max]() mutable {
        auto c = std::make_unique<Connecter>(io, id, a, std::move(mb), eo, ivl, ivl_max);
        Connecter* raw = c.get();
        io.add(std::move(c));
        raw->start();
    });
    return {};
}

void SocketBase::close() {
    if (closed_) return;
    closed_ = true;
    ctx_->unregister_socket(mbox_.get());

    // Stop listeners/connecters first so no reconnect is triggered by the
    // engines we are about to terminate (same I/O thread, FIFO mailbox).
    for (const Owned& o : owned_) {
        o.io->post([io = o.io, id = o.id] {
            if (IoObject* obj = io->find(id)) obj->stop_requested();
        });
    }
    owned_.clear();

    // No more commands will be accepted; hand back pipes still in flight.
    mbox_->close();
    Command cmd;
    while (mbox_->drain(cmd)) {
        if (cmd.type == Command::Type::attach) cmd.pipe->sock_terminate(opts_.linger);
    }
    // No virtual calls here: close() also runs from ~SocketBase. Routing
    // structures only hold raw pointers and are never used after close.
    for (auto& p : pipes_) p->sock_terminate(opts_.linger);
    pipes_.clear();
}

// --------------------------------------------------------------- commands

std::error_code SocketBase::process_commands(int timeout_ms) {
    Command cmd;
    if (mbox_->recv(cmd, timeout_ms)) {
        process(cmd);
        while (mbox_->recv(cmd, 0)) process(cmd);
    }
    if (ctx_terminated_) return errc::terminated;
    return {};
}

void SocketBase::process(Command& cmd) {
    Pipe* p = cmd.pipe.get();
    switch (cmd.type) {
    case Command::Type::attach:
        p->sock_end = this;
        pipes_.push_back(cmd.pipe);
        xattach(p);
        break;
    case Command::Type::activate_read:
        if (p->sock_end == this) xread_activated(p);
        break;
    case Command::Type::activate_write:
        if (p->sock_end == this) xwrite_activated(p);
        break;
    case Command::Type::pipe_term:
        if (p->sock_end == this) handle_pipe_term(p);
        break;
    case Command::Type::stop:
        ctx_terminated_ = true;
        break;
    case Command::Type::call:
        if (cmd.fn) cmd.fn();
        break;
    }
    cmd.pipe.reset();
    cmd.fn = nullptr;
}

void SocketBase::handle_pipe_term(Pipe* p) {
    p->peer_gone = true;
    if (!p->sock_check_read())
        finalize_pipe(p);
    else
        xread_activated(p); // drain what is left; the router finalizes it when empty
}

void SocketBase::finalize_pipe(Pipe* p) {
    if (p->sock_end != this) return;
    xterminated(p);
    p->sock_end = nullptr;
    auto it = std::find_if(pipes_.begin(), pipes_.end(), [p](const auto& x) { return x.get() == p; });
    if (it != pipes_.end()) {
        std::swap(*it, pipes_.back());
        pipes_.pop_back();
    }
}

poll_events SocketBase::events(bool drain_fd) {
    if (closed_) return poll_events::pollerr;
    if (drain_fd) mbox_->on_fd_ready();
    if (process_commands(0)) return poll_events::pollerr;
    poll_events ev = poll_events::none;
    if (xhas_in()) ev |= poll_events::pollin;
    if (xhas_out()) ev |= poll_events::pollout;
    return ev;
}

// ------------------------------------------------------------- send/recv

std::error_code SocketBase::send(message& msg, send_flags flags) {
    if (closed_) return errc::closed;
    msg.set_more(any(flags & send_flags::sndmore));
    if (auto ec = process_commands(0)) return ec;
    std::error_code ec = xsend(msg);
    if (ec != errc::again || any(flags & send_flags::dontwait) || opts_.sndtimeo == 0) return ec;

    const Deadline deadline(opts_.sndtimeo);
    for (;;) {
        const int left = deadline.remaining();
        if (left == 0) return errc::again;
        if (auto e = process_commands(left)) return e;
        ec = xsend(msg);
        if (ec != errc::again) return ec;
    }
}

std::error_code SocketBase::recv(message& msg, recv_flags flags) {
    if (closed_) return errc::closed;
    if (auto ec = process_commands(0)) return ec;
    std::error_code ec = xrecv(msg);
    if (ec != errc::again || any(flags & recv_flags::dontwait) || opts_.rcvtimeo == 0) return ec;

    const Deadline deadline(opts_.rcvtimeo);
    for (;;) {
        const int left = deadline.remaining();
        if (left == 0) return errc::again;
        if (auto e = process_commands(left)) return e;
        ec = xrecv(msg);
        if (ec != errc::again) return ec;
    }
}

// ---------------------------------------------------------------- options

std::error_code SocketBase::xsetopt(option_id, const void*, std::size_t) { return errc::invalid_option; }

std::error_code SocketBase::set_option(option_id id, const void* data, std::size_t size) {
    if (closed_) return errc::closed;
    auto as_int = [&](int& target, int min) -> std::error_code {
        if (size != sizeof(int)) return errc::invalid_option;
        int v;
        std::memcpy(&v, data, sizeof(v));
        if (v < min) return errc::invalid_option;
        target = v;
        return {};
    };
    switch (id) {
    case option_id::sndhwm: return as_int(opts_.sndhwm, 0);
    case option_id::rcvhwm: return as_int(opts_.rcvhwm, 0);
    case option_id::linger: return as_int(opts_.linger, -1);
    case option_id::sndtimeo: return as_int(opts_.sndtimeo, -1);
    case option_id::rcvtimeo: return as_int(opts_.rcvtimeo, -1);
    case option_id::reconnect_ivl: return as_int(opts_.reconnect_ivl, -1);
    case option_id::reconnect_ivl_max: return as_int(opts_.reconnect_ivl_max, 0);
    case option_id::handshake_ivl: return as_int(opts_.handshake_ivl, 0);
    case option_id::zmtp_minor: {
        int v = 0;
        if (auto ec = as_int(v, 0)) return ec;
        if (v > 1) return errc::invalid_option;
        opts_.zmtp_minor = v;
        return {};
    }
    case option_id::maxmsgsize:
        if (size != sizeof(std::int64_t)) return errc::invalid_option;
        std::memcpy(&opts_.maxmsgsize, data, sizeof(std::int64_t));
        return {};
    default:
        // Handle pending attaches first so new peers see the change promptly.
        if (auto ec = process_commands(0); ec && ec != errc::terminated) return ec;
        return xsetopt(id, data, size);
    }
}

std::error_code SocketBase::get_option(option_id id, void* data, std::size_t size) const {
    auto put_int = [&](int v) -> std::error_code {
        if (size != sizeof(int)) return errc::invalid_option;
        std::memcpy(data, &v, sizeof(v));
        return {};
    };
    switch (id) {
    case option_id::sndhwm: return put_int(opts_.sndhwm);
    case option_id::rcvhwm: return put_int(opts_.rcvhwm);
    case option_id::linger: return put_int(opts_.linger);
    case option_id::sndtimeo: return put_int(opts_.sndtimeo);
    case option_id::rcvtimeo: return put_int(opts_.rcvtimeo);
    case option_id::reconnect_ivl: return put_int(opts_.reconnect_ivl);
    case option_id::reconnect_ivl_max: return put_int(opts_.reconnect_ivl_max);
    case option_id::handshake_ivl: return put_int(opts_.handshake_ivl);
    case option_id::zmtp_minor: return put_int(opts_.zmtp_minor);
    case option_id::maxmsgsize:
        if (size != sizeof(std::int64_t)) return errc::invalid_option;
        std::memcpy(data, &opts_.maxmsgsize, sizeof(std::int64_t));
        return {};
    default: return errc::invalid_option;
    }
}

std::string SocketBase::get_string_option(option_id id) const {
    if (id == option_id::last_endpoint) return opts_.last_endpoint;
    throw_error(make_error_code(errc::invalid_option), "mq::socket::get");
}

} // namespace mq::detail
