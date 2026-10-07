#pragma once

#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

#include "core/command.hpp"
#include "core/mailbox.hpp"
#include "mq/message.hpp"
#include "util/cacheline.hpp"
#include "util/intrusive_ptr.hpp"
#include "util/ypipe.hpp"

namespace mq::detail {

class SocketBase;
class Engine;

/// One direction of a Pipe: a ypipe of message frames plus high-water-mark
/// accounting in whole messages.
///
/// HWM protocol (no round-trips on the fast path):
///  - the writer counts messages written; the reader counts messages read and
///    publishes that count every `lwm_batch` messages or when it runs dry;
///  - a writer that finds the pipe full sets `writer_waiting` and re-checks the
///    published count (Dekker-style, seq_cst) so a concurrent publish is never
///    missed; the reader that publishes and sees `writer_waiting` sends one
///    activate_write command.
class PipeDir {
public:
    using queue_t = ypipe<message, 256>;

    explicit PipeDir(int hwm) noexcept
        : hwm_(hwm > 0 ? static_cast<std::uint64_t>(hwm) : 0),
          lwm_batch_(hwm > 1 ? static_cast<std::uint64_t>(hwm) / 2 : 1) {}

    // ---- writer ----
    /// HWM check, to be called before the first frame of a message. With
    /// `will_wait` the writer registers for an activate_write notification.
    bool check_write(bool will_wait) noexcept {
        if (hwm_ == 0) return true;
        if (msgs_written_ - read_cache_ < hwm_) return true;
        read_cache_ = msgs_read_pub_.load(std::memory_order_acquire);
        if (msgs_written_ - read_cache_ < hwm_) return true;
        if (!will_wait) return false;
        writer_waiting_.store(true, std::memory_order_seq_cst);
        read_cache_ = msgs_read_pub_.load(std::memory_order_seq_cst);
        return msgs_written_ - read_cache_ < hwm_;
    }

    void write(message&& m) {
        const bool more = m.more();
        q_.write(std::move(m), more);
        if (!more) ++msgs_written_;
    }

    bool unwrite(message& m) { return q_.unwrite(m); }

    /// False if the reader was asleep and needs an activate_read.
    bool flush() { return q_.flush(); }

    // ---- reader ----
    /// Reads one frame. Sets `notify_writer` if the writer must be woken.
    bool read(message& m, bool& notify_writer) {
        if (!q_.read(m)) {
            if (hwm_ && msgs_read_ != last_pub_) notify_writer = publish();
            return false;
        }
        if (!m.more()) {
            ++msgs_read_;
            if (hwm_ && msgs_read_ - last_pub_ >= lwm_batch_) notify_writer = publish();
        }
        return true;
    }

    bool check_read() { return q_.check_read(); }

private:
    bool publish() noexcept {
        msgs_read_pub_.store(msgs_read_, std::memory_order_seq_cst);
        last_pub_ = msgs_read_;
        return writer_waiting_.load(std::memory_order_seq_cst) &&
               writer_waiting_.exchange(false, std::memory_order_acq_rel);
    }

    queue_t q_;
    const std::uint64_t hwm_;
    const std::uint64_t lwm_batch_;
    // writer-owned
    alignas(cacheline_size) std::uint64_t msgs_written_ = 0;
    std::uint64_t read_cache_ = 0;
    // reader-owned
    alignas(cacheline_size) std::uint64_t msgs_read_ = 0;
    std::uint64_t last_pub_ = 0;
    // shared
    alignas(cacheline_size) std::atomic<std::uint64_t> msgs_read_pub_{0};
    std::atomic<bool> writer_waiting_{false};
};

/// Bidirectional channel between a socket (user thread) and an engine (I/O
/// thread). `out` carries socket->engine traffic, `in` engine->socket.
///
/// Lifetime: refcounted; every command naming a pipe holds a reference. Each
/// side clears its own end pointer (on its own thread) when it is done with the
/// pipe, and commands whose target end pointer is null are ignored.
class Pipe : public RefCounted {
public:
    Pipe(intrusive_ptr<Mailbox> sock_mbox, intrusive_ptr<Mailbox> eng_mbox, int sndhwm, int rcvhwm)
        : out(sndhwm), in(rcvhwm), sock_mbox_(std::move(sock_mbox)), eng_mbox_(std::move(eng_mbox)) {}

    // ---- socket side ----
    bool sock_check_write(bool will_wait) noexcept { return out.check_write(will_wait); }
    void sock_write(message&& m) { out.write(std::move(m)); }
    void sock_flush() {
        if (!out.flush()) notify(*eng_mbox_, Command::Type::activate_read);
    }
    bool sock_read(message& m) {
        bool wake = false;
        const bool ok = in.read(m, wake);
        if (wake) notify(*eng_mbox_, Command::Type::activate_write);
        return ok;
    }
    bool sock_check_read() { return in.check_read(); }
    /// Socket is done with the pipe (close or drained after peer termination).
    void sock_terminate(int linger_ms) {
        linger = linger_ms;
        sock_end = nullptr;
        notify(*eng_mbox_, Command::Type::pipe_term);
    }

    // ---- engine side ----
    bool eng_check_write() noexcept { return in.check_write(true); }
    void eng_write(message&& m) { in.write(std::move(m)); }
    bool eng_unwrite(message& m) { return in.unwrite(m); }
    void eng_flush() {
        if (!in.flush()) notify(*sock_mbox_, Command::Type::activate_read);
    }
    bool eng_read(message& m) {
        bool wake = false;
        const bool ok = out.read(m, wake);
        if (wake) notify(*sock_mbox_, Command::Type::activate_write);
        return ok;
    }
    void eng_terminate() {
        in.flush(); // make every complete message visible before announcing the end
        eng_end = nullptr;
        notify(*sock_mbox_, Command::Type::pipe_term);
    }

    PipeDir out;
    PipeDir in;

    // Socket-thread-only state.
    SocketBase* sock_end = nullptr;
    bool peer_gone = false;      ///< engine terminated; drain `in`, then drop
    std::uint64_t match_gen = 0; ///< PUB fan-out de-duplication stamp
    // Engine-thread-only state.
    Engine* eng_end = nullptr;
    // Topics the engine already announced at handshake (written by the engine
    // before attach, read by the socket when processing attach).
    std::vector<std::string> sub_snapshot;
    // Written by the socket before pipe_term, read by the engine after it.
    int linger = -1;

private:
    void notify(Mailbox& mb, Command::Type t) {
        mb.send(Command{t, intrusive_ptr<Pipe>(this), {}});
    }

    intrusive_ptr<Mailbox> sock_mbox_;
    intrusive_ptr<Mailbox> eng_mbox_;
};

} // namespace mq::detail
