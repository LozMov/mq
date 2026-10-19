#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "core/context_impl.hpp"
#include "core/mailbox.hpp"
#include "core/pipe.hpp"
#include "mq/error.hpp"
#include "mq/flags.hpp"
#include "mq/message.hpp"
#include "mq/options.hpp"
#include "mq/socket_type.hpp"
#include "zmtp/engine.hpp"

namespace mq::detail {

struct SocketOptions {
    int sndhwm = 1000;
    int rcvhwm = 1000;
    int linger = -1;
    int sndtimeo = -1;
    int rcvtimeo = -1;
    int reconnect_ivl = 100;
    int reconnect_ivl_max = 0;
    int handshake_ivl = 30000;
    int zmtp_minor = 1;
    std::int64_t maxmsgsize = -1;
    std::string last_endpoint;
};

/// User-thread side of a socket: options, command processing, pipe
/// bookkeeping, blocking/timeout logic. Routing is in the subclasses.
class SocketBase {
public:
    static std::unique_ptr<SocketBase> create(std::shared_ptr<ContextImpl> ctx, socket_type type);

    virtual ~SocketBase();
    SocketBase(const SocketBase&) = delete;
    SocketBase& operator=(const SocketBase&) = delete;

    [[nodiscard]] socket_type type() const noexcept { return type_; }

    std::error_code bind(std::string_view endpoint);
    std::error_code connect(std::string_view endpoint);
    void close();

    std::error_code send(message& msg, send_flags flags);
    std::error_code recv(message& msg, recv_flags flags);

    std::error_code set_option(option_id id, const void* data, std::size_t size);
    std::error_code get_option(option_id id, void* data, std::size_t size) const;
    [[nodiscard]] std::string get_string_option(option_id id) const;

    [[nodiscard]] int fd() const noexcept { return mbox_->fd(); }
    /// Processes pending commands; with `drain_fd` the eventfd is reset first
    /// (use after an external poller reported fd() readable).
    poll_events events(bool drain_fd);

    /// Process queued commands; blocks up to timeout_ms (0 = no wait) for the
    /// first one. Returns errc::terminated if the context was shut down.
    std::error_code process_commands(int timeout_ms);

    /// Drop a pipe whose engine is gone and whose inbound data was consumed.
    void finalize_pipe(Pipe* p);

protected:
    SocketBase(std::shared_ptr<ContextImpl> ctx, socket_type type);

    // ---- routing hooks (defaults suit a socket that cannot send/receive) ----
    virtual void xattach(Pipe* p) = 0;
    virtual void xterminated(Pipe* p) = 0; ///< remove from routing structures
    virtual std::error_code xsend(message&) { return errc::not_supported; } ///< errc::again if it would block
    virtual std::error_code xrecv(message&) { return errc::not_supported; } ///< errc::again if nothing ready
    virtual bool xhas_in() { return false; }
    virtual bool xhas_out() { return false; }
    virtual void xread_activated(Pipe*) {}
    virtual void xwrite_activated(Pipe*) {}
    virtual std::error_code xsetopt(option_id id, const void* data, std::size_t size);
    [[nodiscard]] virtual intrusive_ptr<SubscriptionSet> subscription_set() const { return {}; }

    SocketOptions opts_;

private:
    void process(Command& cmd);
    template <class Op>
    std::error_code blocking(Op op, bool dontwait, int timeout_ms);
    void handle_pipe_term(Pipe* p);
    [[nodiscard]] ConnectionOptions connection_options() const;

    struct Owned {
        IoThread* io;
        std::uint64_t id;
    };

    std::shared_ptr<ContextImpl> ctx_;
    intrusive_ptr<Mailbox> mbox_;
    socket_type type_;
    std::vector<intrusive_ptr<Pipe>> pipes_;
    std::vector<Owned> owned_;
    bool ctx_terminated_ = false;
    bool closed_ = false;
};

} // namespace mq::detail
