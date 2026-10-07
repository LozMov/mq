#include "zmtp/engine.hpp"

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <sys/socket.h>
#include <unistd.h>

#include "transport/connecter.hpp"

namespace mq::detail {

using zmtp::Decoder;
using access = detail::msg_access;

void Engine::create(IoThread& io, int fd, intrusive_ptr<Mailbox> sock_mbox, const EngineOptions& opts,
                    std::uint64_t connecter_id) {
    if (io.stopping()) {
        ::close(fd);
        return;
    }
    const auto id = next_object_id();
    auto e = std::make_unique<Engine>(io, id, fd, std::move(sock_mbox), opts, connecter_id);
    Engine* raw = e.get();
    io.add(std::move(e));
    raw->start();
}

Engine::Engine(IoThread& io, std::uint64_t id, int fd, intrusive_ptr<Mailbox> sock_mbox, const EngineOptions& opts,
               std::uint64_t connecter_id)
    : IoObject(io, id), fd_(fd), sock_mbox_(std::move(sock_mbox)), opts_(opts), connecter_id_(connecter_id),
      inbuf_(std::make_unique<unsigned char[]>(in_capacity)), decoder_(opts.maxmsgsize) {
    io_.adjust_load(1);
}

Engine::~Engine() {
    io_.adjust_load(-1);
    if (fd_ >= 0) ::close(fd_);
}

void Engine::start() {
    handle_ = io_.reactor().add_fd(fd_, this);
    io_.reactor().set_pollin(handle_);
    if (opts_.handshake_ivl > 0) io_.reactor().add_timer(opts_.handshake_ivl, this, handshake_timer);

    // Send our whole greeting right away; never wait for the peer's.
    std::array<unsigned char, zmtp::greeting_size> g;
    zmtp::make_greeting(g, opts_.zmtp_minor);
    out_.append_copy(g.data(), g.size());
    restart_output();
}

// ---------------------------------------------------------------- input path

void Engine::in_event() {
    if (state_ == State::closed) return;
    if (input_stalled_) {
        io_.reactor().reset_pollin(handle_);
        return;
    }
    std::size_t budget = in_budget;
    while (budget > 0 && state_ != State::closed && !input_stalled_) {
        // Large frame body outstanding and nothing buffered: read straight into it.
        if (state_ == State::active && in_rpos_ == in_wpos_) {
            auto direct = decoder_.direct_buffer(direct_read_min);
            if (!direct.empty()) {
                const ssize_t n = ::recv(fd_, direct.data(), direct.size(), 0);
                if (n == 0) return terminate();
                if (n < 0) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) break;
                    return terminate();
                }
                budget -= std::min(budget, static_cast<std::size_t>(n));
                message frame;
                if (decoder_.direct_advance(static_cast<std::size_t>(n), frame) == Decoder::Result::frame &&
                    !handle_frame(std::move(frame)))
                    break;
                if (static_cast<std::size_t>(n) < direct.size()) break;
                continue;
            }
        }

        if (in_rpos_ == in_wpos_) {
            in_rpos_ = in_wpos_ = 0;
        } else if (in_wpos_ == in_capacity) { // defensive: never recv() into a 0-byte window
            std::memmove(inbuf_.get(), inbuf_.get() + in_rpos_, in_wpos_ - in_rpos_);
            in_wpos_ -= in_rpos_;
            in_rpos_ = 0;
        }
        const std::size_t room = in_capacity - in_wpos_;
        const ssize_t n = ::recv(fd_, inbuf_.get() + in_wpos_, room, 0);
        if (n == 0) return terminate();
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) break;
            return terminate();
        }
        in_wpos_ += static_cast<std::size_t>(n);
        budget -= std::min(budget, static_cast<std::size_t>(n));
        if (!process_input()) break;
        if (static_cast<std::size_t>(n) < room) break; // kernel buffer drained
    }
    flush_input();
}

void Engine::error_event() {
    // A hang-up while stalled cannot be read through; give up on the stream.
    if (input_stalled_) return terminate();
    in_event();
}

bool Engine::process_input() {
    while (in_rpos_ < in_wpos_ && state_ != State::closed) {
        if (state_ == State::greeting) {
            const std::size_t n = std::min(zmtp::greeting_size - greeting_got_, in_wpos_ - in_rpos_);
            std::memcpy(greeting_.data() + greeting_got_, inbuf_.get() + in_rpos_, n);
            greeting_got_ += n;
            in_rpos_ += n;
            if (greeting_got_ < zmtp::greeting_size) return true;
            auto g = zmtp::parse_greeting(greeting_);
            if (!g) {
                terminate();
                return false;
            }
            peer_minor_ = std::min(g->minor, opts_.zmtp_minor);
            state_ = State::handshake;
            queue_command(zmtp::make_ready(opts_.type));
            continue;
        }

        const unsigned char* p = inbuf_.get() + in_rpos_;
        message frame;
        const auto r = decoder_.decode(p, inbuf_.get() + in_wpos_, frame);
        in_rpos_ = static_cast<std::size_t>(p - inbuf_.get());
        if (r == Decoder::Result::error) {
            terminate();
            return false;
        }
        if (r == Decoder::Result::need_more) return true;
        if (!handle_frame(std::move(frame))) return false;
    }
    return state_ != State::closed;
}

bool Engine::handle_frame(message&& frame) {
    if (access::is_command(frame)) return handle_command(frame);
    if (state_ != State::active) { // data before the handshake completed
        terminate();
        return false;
    }
    return push_frame(std::move(frame));
}

bool Engine::handle_command(const message& frame) {
    auto cmd = zmtp::parse_command({static_cast<const unsigned char*>(frame.data()), frame.size()});
    if (!cmd) {
        terminate();
        return false;
    }

    if (state_ == State::handshake) {
        if (cmd->name != "READY") {
            terminate();
            return false;
        }
        auto props = zmtp::parse_properties(cmd->data);
        if (!props) {
            terminate();
            return false;
        }
        auto peer_type = zmtp::find_property(*props, "Socket-Type");
        if (!peer_type || !zmtp::compatible(opts_.type, *peer_type)) {
            queue_command(zmtp::make_error("Invalid socket type"));
            terminate();
            return false;
        }
        handshake_done();
        return state_ != State::closed;
    }

    const std::string_view name = cmd->name;
    if (name == "SUBSCRIBE" || name == "CANCEL") {
        if (opts_.type == socket_type::pub && !socket_gone_) {
            message m(cmd->data.data(), cmd->data.size());
            if (name == "SUBSCRIBE")
                access::set_subscribe(m);
            else
                access::set_cancel(m);
            pipe_->eng_write(std::move(m)); // subscriptions bypass the HWM
            input_pending_flush_ = true;
        }
        return true;
    }
    if (name == "PING") {
        // PING: ttl (2 bytes) + context; reply PONG with the same context.
        std::vector<unsigned char> body;
        zmtp::append_command_name(body, "PONG");
        if (cmd->data.size() > 2) body.insert(body.end(), cmd->data.begin() + 2, cmd->data.end());
        queue_command(body);
        return true;
    }
    if (name == "ERROR") {
        terminate();
        return false;
    }
    return true; // PONG and unknown commands are ignored
}

bool Engine::push_frame(message&& m) {
    if (socket_gone_) return true; // nobody will read it
    if (!in_multipart_ && !pipe_->eng_check_write()) {
        stalled_ = std::move(m);
        input_stalled_ = true;
        io_.reactor().reset_pollin(handle_);
        return false;
    }
    in_multipart_ = m.more();
    pipe_->eng_write(std::move(m));
    input_pending_flush_ = true;
    return true;
}

void Engine::flush_input() {
    if (pipe_ && input_pending_flush_) {
        input_pending_flush_ = false;
        pipe_->eng_flush();
    }
}

void Engine::restart_input() {
    if (state_ == State::closed || !input_stalled_) return;
    if (!pipe_->eng_check_write()) return; // still full
    input_stalled_ = false;
    in_multipart_ = stalled_.more();
    pipe_->eng_write(std::move(stalled_));
    input_pending_flush_ = true;
    if (process_input()) io_.reactor().set_pollin(handle_);
    flush_input();
}

void Engine::handshake_done() {
    io_.reactor().cancel_timer(this, handshake_timer);
    state_ = State::active;
    pipe_ = make_intrusive<Pipe>(sock_mbox_, io_.mailbox(), opts_.sndhwm, opts_.rcvhwm);
    pipe_->eng_end = this;
    // Put our reading end to sleep so the socket's first flush wakes us.
    [[maybe_unused]] const bool any = pipe_->out.check_read();
    if (opts_.subscriptions) {
        // Announce current subscriptions right away; the socket only sends the
        // difference once it processes the attach (see Sub::xattach).
        auto& announced = pipe_->sub_snapshot;
        announced = opts_.subscriptions->snapshot();
        std::size_t n = 0;
        for (; n < announced.size(); ++n) {
            // Whatever does not fit in the staging buffer is left to the socket.
            if (announced[n].size() + 2 * zmtp::max_header_size + 16 > out_.space()) break;
            message m(announced[n]);
            access::set_subscribe(m);
            encode(std::move(m));
        }
        announced.resize(n);
        restart_output();
    }
    if (!sock_mbox_->send(Command{Command::Type::attach, pipe_, {}})) {
        terminate(); // socket already closed
        return;
    }
}

// --------------------------------------------------------------- output path

void Engine::queue_command(const std::vector<unsigned char>& body) {
    unsigned char hdr[zmtp::max_header_size];
    const std::size_t hl = zmtp::encode_header(hdr, zmtp::flag_command, body.size());
    out_.append_copy(hdr, hl);
    out_.append_copy(body.data(), body.size());
    restart_output();
}

void Engine::restart_output() {
    if (state_ == State::closed || output_active_) return;
    output_active_ = true;
    out_event();
}

void Engine::encode(message&& m) {
    unsigned char hdr[zmtp::max_header_size + 16];
    std::size_t hl;
    if (access::is_subscribe(m) || access::is_cancel(m)) {
        const bool sub = access::is_subscribe(m);
        if (peer_minor_ >= 1) {
            const std::string_view name = sub ? "SUBSCRIBE" : "CANCEL";
            hl = zmtp::encode_header(hdr, zmtp::flag_command, 1 + name.size() + m.size());
            hdr[hl++] = static_cast<unsigned char>(name.size());
            std::memcpy(hdr + hl, name.data(), name.size());
            hl += name.size();
        } else { // ZMTP 3.0: subscription is a data frame prefixed with 1/0
            hl = zmtp::encode_header(hdr, 0, 1 + m.size());
            hdr[hl++] = sub ? 1 : 0;
        }
    } else {
        hl = zmtp::encode_header(hdr, m.more() ? zmtp::flag_more : 0, m.size());
    }
    out_.append_copy(hdr, hl);
    if (m.size() > copy_threshold && !access::is_inline(m))
        out_.append_ref(std::move(m));
    else
        out_.append_copy(m.data(), m.size());
}

void Engine::fill_output() {
    constexpr std::size_t worst_case = copy_threshold + zmtp::max_header_size + 16;
    message m;
    while (!out_.iov_full() && out_.pending() < zmtp::OutBuffer::capacity && out_.space() >= worst_case) {
        if (!pipe_->eng_read(m)) break; // pipe empty: reader now asleep, socket will signal
        encode(std::move(m));
    }
}

void Engine::out_event() {
    if (state_ == State::closed) return;
    for (int i = 0; i < 16; ++i) {
        if (out_.empty()) {
            if (state_ == State::active && pipe_) fill_output();
            if (out_.empty()) {
                output_active_ = false;
                io_.reactor().reset_pollout(handle_);
                if (socket_gone_) terminate(); // linger complete
                return;
            }
        }
        const ssize_t n = out_.send(fd_);
        if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            return terminate();
        }
        if (!out_.empty()) break; // partial write: kernel buffer is full
    }
    output_active_ = true;
    io_.reactor().set_pollout(handle_);
}

// ---------------------------------------------------------------- lifecycle

void Engine::timer_event(int) { terminate(); } // handshake or linger timeout

void Engine::socket_closed(int linger_ms) {
    if (state_ == State::closed) return;
    socket_gone_ = true;
    if (linger_ms == 0) return terminate();
    if (linger_ms > 0) io_.reactor().add_timer(linger_ms, this, linger_timer);
    if (input_stalled_) { // nobody reads any more: drop input, keep detecting EOF
        input_stalled_ = false;
        stalled_ = message();
        io_.reactor().set_pollin(handle_);
    }
    if (!output_active_) restart_output(); // terminates right away if nothing is pending
}

void Engine::stop_requested() {
    if (!socket_gone_) terminate(); // lingering engines finish on their own
}

void Engine::terminate() {
    if (state_ == State::closed) return;
    const bool was_active = state_ == State::active;
    state_ = State::closed;
    io_.reactor().cancel_timer(this, handshake_timer);
    io_.reactor().cancel_timer(this, linger_timer);
    io_.reactor().rm_fd(handle_);
    ::close(fd_);
    fd_ = -1;
    if (pipe_) {
        if (!socket_gone_) {
            message partial; // roll back a half-received multipart message
            while (pipe_->eng_unwrite(partial)) {
            }
            pipe_->eng_terminate();
        } else {
            pipe_->eng_end = nullptr;
        }
        pipe_.reset();
    }
    stalled_ = message();
    if (connecter_id_)
        if (auto* c = dynamic_cast<Connecter*>(io_.find(connecter_id_))) c->engine_closed(was_active);
    io_.remove(id_);
}

} // namespace mq::detail
