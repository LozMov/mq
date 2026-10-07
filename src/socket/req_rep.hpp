#pragma once

#include <vector>

#include "socket/fq.hpp"
#include "socket/socket_base.hpp"

namespace mq::detail {

/// REQ: strict send/recv alternation, round-robin over peers. Each request is
/// prefixed with an empty delimiter frame; the reply is accepted only from the
/// pipe the request went to and must start with that delimiter.
class Req final : public SocketBase {
public:
    explicit Req(std::shared_ptr<ContextImpl> ctx) : SocketBase(std::move(ctx), socket_type::req) {}

protected:
    void xattach(Pipe* p) override;
    std::error_code xsend(message& m) override;
    std::error_code xrecv(message& m) override;
    bool xhas_in() override;
    bool xhas_out() override;
    void xread_activated(Pipe* p) override;
    void xwrite_activated(Pipe* p) override { lb_.activated(p); }
    void xterminated(Pipe* p) override;

private:
    enum class State { send_start, send_more, recv_start, recv_more };

    bool read_reply(message& m);

    LoadBalancer lb_;
    Pipe* reply_pipe_ = nullptr;
    State state_ = State::send_start;
};

/// REP: fair-queues requests, remembers the routing envelope (all frames up to
/// and including the empty delimiter) and sends the reply back with it.
class Rep final : public SocketBase {
public:
    explicit Rep(std::shared_ptr<ContextImpl> ctx) : SocketBase(std::move(ctx), socket_type::rep) {}

protected:
    void xattach(Pipe* p) override { fq_.attach(p); }
    std::error_code xsend(message& m) override;
    std::error_code xrecv(message& m) override;
    bool xhas_in() override;
    bool xhas_out() override { return state_ == State::send_start || state_ == State::send_more; }
    void xread_activated(Pipe* p) override { fq_.activated(p); }
    void xwrite_activated(Pipe*) override {}
    void xterminated(Pipe* p) override;

private:
    enum class State { recv_start, recv_more, send_start, send_more };

    FairQueue fq_;
    std::vector<message> envelope_;
    Pipe* reply_pipe_ = nullptr;
    bool dropping_ = false;
    State state_ = State::recv_start;
};

} // namespace mq::detail
