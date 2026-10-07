#pragma once

#include <cstdint>
#include <string_view>

namespace mq {

/// Socket types. Numeric values match libzmq's ZMQ_* constants.
enum class socket_type : std::uint8_t {
    pub = 1,
    sub = 2,
    req = 3,
    rep = 4,
};

/// ZMTP "Socket-Type" metadata name.
constexpr std::string_view socket_type_name(socket_type t) noexcept {
    switch (t) {
    case socket_type::pub: return "PUB";
    case socket_type::sub: return "SUB";
    case socket_type::req: return "REQ";
    case socket_type::rep: return "REP";
    }
    return "";
}

} // namespace mq
