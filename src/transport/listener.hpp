#pragma once

#include "core/io_thread.hpp"
#include "zmtp/engine.hpp"

namespace mq::detail {

/// Accepts TCP connections on an already bound + listening fd and spawns an
/// Engine for each on the least-loaded I/O thread.
class Listener final : public IoObject {
public:
    Listener(IoThread& io, std::uint64_t id, int fd, intrusive_ptr<Mailbox> sock_mbox, const ConnectionOptions& opts);
    ~Listener() override;

    void start();
    void terminate();
    void stop_requested() override { terminate(); }

private:
    void in_event() override;

    int fd_;
    Reactor::handle_t handle_ = nullptr;
    intrusive_ptr<Mailbox> sock_mbox_;
    ConnectionOptions opts_;
};

} // namespace mq::detail
