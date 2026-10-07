#pragma once

#include "core/io_thread.hpp"
#include "transport/address.hpp"
#include "zmtp/engine.hpp"

namespace mq::detail {

/// Establishes (and re-establishes, with backoff) an outgoing TCP connection.
class Connecter final : public IoObject {
public:
    Connecter(IoThread& io, std::uint64_t id, const TcpAddress& addr, intrusive_ptr<Mailbox> sock_mbox,
              const EngineOptions& opts, int reconnect_ivl, int reconnect_ivl_max);
    ~Connecter() override;

    void start();
    void terminate();
    void stop_requested() override { terminate(); }

    /// Called by the engine this connecter created when it shuts down.
    void engine_closed(bool was_connected);

private:
    enum : int { reconnect_timer = 1 };

    void in_event() override { out_event(); }
    void out_event() override;
    void timer_event(int id) override;

    void start_connecting();
    void connected();
    void schedule_reconnect();
    void close_fd();

    TcpAddress addr_;
    intrusive_ptr<Mailbox> sock_mbox_;
    EngineOptions opts_;
    int reconnect_ivl_;
    int reconnect_ivl_max_;
    int current_ivl_;
    int fd_ = -1;
    Reactor::handle_t handle_ = nullptr;
    bool timer_armed_ = false;
    bool terminated_ = false;
};

} // namespace mq::detail
