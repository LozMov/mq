#pragma once

#include <cstdint>
#include <span>
#include <string>

#include "mq/message.hpp"

namespace mq::detail::zmtp {

/// Incremental ZMTP 3.x frame decoder. Feed arbitrary byte chunks; complete
/// frames come out one at a time with their MORE and COMMAND flags set.
class Decoder {
public:
    enum class Result { need_more, frame, error };

    explicit Decoder(std::int64_t maxmsgsize = -1) noexcept : maxmsgsize_(maxmsgsize) {}

    /// Consumes bytes from [p, end). On Result::frame, `out` holds the frame and
    /// `p` points just past it.
    Result decode(const unsigned char*& p, const unsigned char* end, message& out);

    /// While inside a frame body with at least `min_size` bytes outstanding,
    /// returns the remaining body region so the caller can recv() straight into
    /// it (zero-copy for large frames). Empty otherwise.
    std::span<unsigned char> direct_buffer(std::size_t min_size) noexcept;
    /// Account for `n` bytes written into direct_buffer().
    Result direct_advance(std::size_t n, message& out) noexcept;

    [[nodiscard]] const std::string& error() const noexcept { return error_; }

private:
    enum class State { flags, size, body };

    Result fail(std::string what) {
        error_ = std::move(what);
        return Result::error;
    }
    Result begin_body(message& out);
    void finish(message& out) noexcept;

    std::int64_t maxmsgsize_;
    State state_ = State::flags;
    std::uint8_t flags_ = 0;
    unsigned char size_buf_[8]{};
    std::size_t size_need_ = 0;
    std::size_t size_got_ = 0;
    message msg_;
    std::size_t body_size_ = 0;
    std::size_t body_got_ = 0;
    std::string error_;
};

} // namespace mq::detail::zmtp
