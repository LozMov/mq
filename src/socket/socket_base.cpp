#include "socket/socket_base.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <limits>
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

ConnectionOptions SocketBase::connection_options() const {
    ConnectionOptions e;
    e.type = type_;
    e.sndhwm = opts_.sndhwm;
    e.rcvhwm = opts_.rcvhwm;
    e.handshake_ivl = opts_.handshake_ivl;
    e.reconnect_ivl = opts_.reconnect_ivl;
    e.reconnect_ivl_max = opts_.reconnect_ivl_max;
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
    io.post([&io, id, fd, mb = mbox_, co = connection_options()]() mutable {
        io.spawn<Listener>(id, fd, std::move(mb), co).start();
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
    io.post([&io, id, a = *addr, mb = mbox_, co = connection_options()]() mutable {
        io.spawn<Connecter>(id, a, std::move(mb), co).start();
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

template <class Op>
std::error_code SocketBase::blocking(Op op, bool dontwait, int timeout_ms) {
    if (auto ec = process_commands(0)) return ec;
    std::error_code ec = op();
    if (ec != errc::again || dontwait || timeout_ms == 0) return ec;

    const Deadline deadline(timeout_ms);
    for (;;) {
        const int left = deadline.remaining();
        if (left == 0) return errc::again;
        if (auto e = process_commands(left)) return e;
        ec = op();
        if (ec != errc::again) return ec;
    }
}

std::error_code SocketBase::send(message& msg, send_flags flags) {
    if (closed_) return errc::closed;
    msg.set_more(any(flags & send_flags::sndmore));
    return blocking([&] { return xsend(msg); }, any(flags & send_flags::dontwait), opts_.sndtimeo);
}

std::error_code SocketBase::recv(message& msg, recv_flags flags) {
    if (closed_) return errc::closed;
    return blocking([&] { return xrecv(msg); }, any(flags & recv_flags::dontwait), opts_.rcvtimeo);
}

// ---------------------------------------------------------------- options

std::error_code SocketBase::xsetopt(option_id, const void*, std::size_t) { return errc::invalid_option; }

namespace {
struct IntOption {
    option_id id;
    int SocketOptions::* field;
    int min;
    int max;
};
constexpr int no_max = std::numeric_limits<int>::max();
constexpr IntOption int_options[] = {
    {option_id::sndhwm, &SocketOptions::sndhwm, 0, no_max},
    {option_id::rcvhwm, &SocketOptions::rcvhwm, 0, no_max},
    {option_id::linger, &SocketOptions::linger, -1, no_max},
    {option_id::sndtimeo, &SocketOptions::sndtimeo, -1, no_max},
    {option_id::rcvtimeo, &SocketOptions::rcvtimeo, -1, no_max},
    {option_id::reconnect_ivl, &SocketOptions::reconnect_ivl, -1, no_max},
    {option_id::reconnect_ivl_max, &SocketOptions::reconnect_ivl_max, 0, no_max},
    {option_id::handshake_ivl, &SocketOptions::handshake_ivl, 0, no_max},
    {option_id::zmtp_minor, &SocketOptions::zmtp_minor, 0, 1},
};
const IntOption* find_int_option(option_id id) {
    for (const auto& o : int_options)
        if (o.id == id) return &o;
    return nullptr;
}
} // namespace

std::error_code SocketBase::set_option(option_id id, const void* data, std::size_t size) {
    if (closed_) return errc::closed;
    if (const IntOption* o = find_int_option(id)) {
        if (size != sizeof(int)) return errc::invalid_option;
        int v;
        std::memcpy(&v, data, sizeof(v));
        if (v < o->min || v > o->max) return errc::invalid_option;
        opts_.*o->field = v;
        return {};
    }
    if (id == option_id::maxmsgsize) {
        if (size != sizeof(std::int64_t)) return errc::invalid_option;
        std::memcpy(&opts_.maxmsgsize, data, sizeof(std::int64_t));
        return {};
    }
    // Handle pending attaches first so new peers see the change promptly.
    if (auto ec = process_commands(0); ec && ec != errc::terminated) return ec;
    return xsetopt(id, data, size);
}

std::error_code SocketBase::get_option(option_id id, void* data, std::size_t size) const {
    if (const IntOption* o = find_int_option(id)) {
        if (size != sizeof(int)) return errc::invalid_option;
        std::memcpy(data, &(opts_.*o->field), sizeof(int));
        return {};
    }
    if (id == option_id::maxmsgsize) {
        if (size != sizeof(std::int64_t)) return errc::invalid_option;
        std::memcpy(data, &opts_.maxmsgsize, sizeof(std::int64_t));
        return {};
    }
    return errc::invalid_option;
}

std::string SocketBase::get_string_option(option_id id) const {
    if (id == option_id::last_endpoint) return opts_.last_endpoint;
    throw_error(make_error_code(errc::invalid_option), "mq::socket::get");
}

} // namespace mq::detail
