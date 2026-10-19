#pragma once

#include <array>
#include <cstdint>
#include <memory>

#include "core/io_thread.hpp"
#include "core/pipe.hpp"
#include "core/reactor.hpp"
#include "core/subscriptions.hpp"
#include "mq/message.hpp"
#include "mq/socket_type.hpp"
#include "zmtp/decoder.hpp"
#include "zmtp/out_buffer.hpp"
#include "zmtp/protocol.hpp"

namespace mq::detail {

/// Per-endpoint snapshot of the owning socket's options, shared by its
/// listener/connecter and every engine they create.
struct ConnectionOptions {
    socket_type type = socket_type::pub;
    int sndhwm = 1000;
    int rcvhwm = 1000;
    int handshake_ivl = 30000;
    int reconnect_ivl = 100;
    int reconnect_ivl_max = 0;
    std::int64_t maxmsgsize = -1;
    int zmtp_minor = 1;
    intrusive_ptr<SubscriptionSet> subscriptions; ///< SUB only
};

/// One ZMTP connection on an I/O thread: owns the fd, runs the greeting and
/// NULL-mechanism handshake, then moves frames between the TCP stream and the
/// socket's pipe. (libzmq's session and stream engine merged into one object.)
class Engine final : public IoObject {
public:
    /// Creates the engine on `io` (must be called on that thread) and starts it.
    static void create(IoThread& io, int fd, intrusive_ptr<Mailbox> sock_mbox, const ConnectionOptions& opts,
                       std::uint64_t connecter_id);

    Engine(IoThread& io, std::uint64_t id, int fd, intrusive_ptr<Mailbox> sock_mbox, const ConnectionOptions& opts,
           std::uint64_t connecter_id);
    ~Engine() override;

    // Commands from the socket side.
    void restart_output(); ///< activate_read: socket wrote into the out pipe
    void restart_input();  ///< activate_write: socket freed room in the in pipe
    void socket_closed(int linger_ms);
    void stop_requested() override;

private:
    enum class State { greeting, handshake, active, closed };

    static constexpr std::size_t in_capacity = 64 * 1024;
    static constexpr std::size_t direct_read_min = 8 * 1024;
    static constexpr std::size_t copy_threshold = 1024;
    static constexpr std::size_t in_budget = 256 * 1024;

    void start();
    void in_event() override;
    void out_event() override;
    void error_event() override;

    bool process_input();         // false: engine stopped processing (error, stall)
    bool handle_frame(message&& frame);
    bool handle_command(const message& frame);
    bool push_frame(message&& m); // false: stalled on HWM
    void handshake_done();
    void fill_output();
    void encode(message&& m);
    void queue_command(const std::vector<unsigned char>& body);
    void flush_input();
    void terminate();

    int fd_;
    Reactor::handle_t handle_ = nullptr;
    Reactor::timer_id handshake_timer_ = 0;
    Reactor::timer_id linger_timer_ = 0;
    intrusive_ptr<Mailbox> sock_mbox_;
    ConnectionOptions opts_;
    std::uint64_t connecter_id_;
    intrusive_ptr<Pipe> pipe_;
    State state_ = State::greeting;
    int peer_minor_ = 0; // effective ZMTP minor version (min of both sides)

    // input
    std::unique_ptr<unsigned char[]> inbuf_;
    std::size_t in_rpos_ = 0;
    std::size_t in_wpos_ = 0;
    std::array<unsigned char, zmtp::greeting_size> greeting_{};
    std::size_t greeting_got_ = 0;
    zmtp::Decoder decoder_;
    message stalled_;
    bool input_stalled_ = false;
    bool in_multipart_ = false;
    bool input_pending_flush_ = false;

    // output
    zmtp::OutBuffer out_;
    bool output_active_ = false;

    // socket closed: drain output then close
    bool socket_gone_ = false;
};

} // namespace mq::detail
