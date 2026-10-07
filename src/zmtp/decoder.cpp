#include "zmtp/decoder.hpp"

#include <algorithm>
#include <cstring>
#include <new>

#include "zmtp/protocol.hpp"

namespace mq::detail::zmtp {

Decoder::Result Decoder::decode(const unsigned char*& p, const unsigned char* end, message& out) {
    while (p < end) {
        switch (state_) {
        case State::flags:
            flags_ = *p++;
            if (flags_ & reserved_flags) return fail("reserved frame flag bits set");
            if ((flags_ & flag_command) && (flags_ & flag_more)) return fail("command frame with MORE flag");
            size_need_ = (flags_ & flag_long) ? 8 : 1;
            size_got_ = 0;
            state_ = State::size;
            break;

        case State::size: {
            const std::size_t n = std::min<std::size_t>(static_cast<std::size_t>(end - p), size_need_ - size_got_);
            std::memcpy(size_buf_ + size_got_, p, n);
            size_got_ += n;
            p += n;
            if (size_got_ < size_need_) return Result::need_more;
            if (begin_body(out) == Result::error) return Result::error;
            if (state_ == State::flags) return Result::frame; // empty body
            break;
        }

        case State::body: {
            const std::size_t n = std::min<std::size_t>(static_cast<std::size_t>(end - p), body_size_ - body_got_);
            std::memcpy(static_cast<unsigned char*>(msg_.data()) + body_got_, p, n);
            body_got_ += n;
            p += n;
            if (body_got_ == body_size_) {
                finish(out);
                return Result::frame;
            }
            break;
        }
        }
    }
    return Result::need_more;
}

Decoder::Result Decoder::begin_body(message& out) {
    std::uint64_t size = 0;
    if (size_need_ == 1) {
        size = size_buf_[0];
    } else {
        for (int i = 0; i < 8; ++i) size = (size << 8) | size_buf_[i];
        if (size >> 63) return fail("frame size out of range");
    }
    if (maxmsgsize_ >= 0 && size > static_cast<std::uint64_t>(maxmsgsize_)) return fail("frame exceeds maxmsgsize");
    try {
        msg_.rebuild(static_cast<std::size_t>(size));
    } catch (const std::bad_alloc&) {
        return fail("cannot allocate frame");
    }
    body_size_ = static_cast<std::size_t>(size);
    body_got_ = 0;
    state_ = State::body;
    if (body_size_ == 0) finish(out);
    return Result::need_more;
}

void Decoder::finish(message& out) noexcept {
    msg_.set_more(flags_ & flag_more);
    if (flags_ & flag_command) detail::msg_access::set_command(msg_);
    out = std::move(msg_);
    state_ = State::flags;
}

std::span<unsigned char> Decoder::direct_buffer(std::size_t min_size) noexcept {
    if (state_ != State::body || body_size_ - body_got_ < min_size) return {};
    return {static_cast<unsigned char*>(msg_.data()) + body_got_, body_size_ - body_got_};
}

Decoder::Result Decoder::direct_advance(std::size_t n, message& out) noexcept {
    body_got_ += n;
    if (body_got_ == body_size_) {
        finish(out);
        return Result::frame;
    }
    return Result::need_more;
}

} // namespace mq::detail::zmtp
