#include "socket/req_rep.hpp"

#include "mq/error.hpp"

namespace mq::detail {

// ===================================================================== REQ

void Req::xattach(Pipe* p) { lb_.attach(p); }

void Req::xterminated(Pipe* p) {
    lb_.terminated(p);
    if (p == reply_pipe_) reply_pipe_ = nullptr;
}

std::error_code Req::xsend(message& m) {
    if (state_ == State::recv_start || state_ == State::recv_more) return errc::fsm;
    if (state_ == State::send_start) {
        Pipe* p = lb_.select();
        if (!p) return errc::again;
        reply_pipe_ = p;
        message delimiter;
        delimiter.set_more(true);
        p->sock_write(std::move(delimiter));
        state_ = State::send_more;
    }
    const bool more = m.more();
    if (reply_pipe_)
        reply_pipe_->sock_write(std::move(m));
    else
        m = message(); // peer vanished mid-request
    if (!more) {
        if (reply_pipe_) reply_pipe_->sock_flush();
        state_ = State::recv_start;
    }
    return {};
}

bool Req::read_reply(message& m) {
    if (!reply_pipe_) return false; // peer gone: like libzmq, wait (RCVTIMEO is the way out)
    Pipe* p = reply_pipe_;
    if (p->sock_read(m)) return true;
    if (p->peer_gone) finalize_pipe(p);
    return false;
}

std::error_code Req::xrecv(message& m) {
    if (state_ == State::send_start || state_ == State::send_more) return errc::fsm;
    for (;;) {
        if (state_ == State::recv_start) {
            if (!read_reply(m)) return errc::again;
            if (!m.empty() || !m.more()) {
                // Not a well-formed reply: drop the whole message.
                while (m.more() && read_reply(m)) {
                }
                continue;
            }
            state_ = State::recv_more; // delimiter consumed
        }
        if (!read_reply(m)) return errc::again;
        if (!m.more()) state_ = State::send_start;
        return {};
    }
}

void Req::xread_activated(Pipe* p) {
    if (p == reply_pipe_) return; // xrecv reads it
    // Stray traffic from a peer we are not waiting on.
    message m;
    while (p->sock_read(m)) {
    }
    if (p->peer_gone) finalize_pipe(p);
}

bool Req::xhas_in() {
    if (state_ != State::recv_start && state_ != State::recv_more) return false;
    return reply_pipe_ && reply_pipe_->sock_check_read();
}

bool Req::xhas_out() { return state_ == State::send_start && lb_.has_out(); }

// ===================================================================== REP

void Rep::xterminated(Pipe* p) {
    fq_.terminated(p);
    if (p == reply_pipe_) reply_pipe_ = nullptr;
}

std::error_code Rep::xrecv(message& m) {
    if (state_ == State::send_start || state_ == State::send_more) return errc::fsm;

    if (state_ == State::recv_more) {
        if (!fq_.recv(m, nullptr, *this)) return errc::again;
        if (!m.more()) state_ = State::send_start;
        return {};
    }

    for (;;) {
        Pipe* from = nullptr;
        if (!fq_.recv(m, &from, *this)) return errc::again;

        // Collect the envelope: frames up to and including the empty delimiter.
        envelope_.clear();
        bool delimited = false;
        while (m.more()) {
            const bool is_delimiter = m.empty();
            envelope_.push_back(std::move(m));
            if (is_delimiter) {
                delimited = true;
                break;
            }
            if (!fq_.recv(m, &from, *this)) break;
        }
        if (!delimited) { // malformed request: drop it entirely
            while (m.more() && fq_.recv(m, &from, *this)) {
            }
            envelope_.clear();
            continue;
        }
        if (!fq_.recv(m, &from, *this)) { // delimiter but no body: drop
            envelope_.clear();
            continue;
        }
        reply_pipe_ = from;
        state_ = m.more() ? State::recv_more : State::send_start;
        return {};
    }
}

std::error_code Rep::xsend(message& m) {
    if (state_ == State::recv_start || state_ == State::recv_more) return errc::fsm;
    if (state_ == State::send_start) {
        dropping_ = !(reply_pipe_ && reply_pipe_->sock_check_write(false));
        if (!dropping_)
            for (auto& e : envelope_) {
                e.set_more(true);
                reply_pipe_->sock_write(std::move(e));
            }
        envelope_.clear();
        state_ = State::send_more;
    }
    const bool more = m.more();
    if (!dropping_ && reply_pipe_)
        reply_pipe_->sock_write(std::move(m));
    else
        m = message(); // requester is gone or full: reply is dropped, like libzmq
    if (!more) {
        if (!dropping_ && reply_pipe_) reply_pipe_->sock_flush();
        reply_pipe_ = nullptr;
        state_ = State::recv_start;
    }
    return {};
}

bool Rep::xhas_in() {
    if (state_ != State::recv_start && state_ != State::recv_more) return false;
    return fq_.has_in(*this);
}

} // namespace mq::detail
