#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace mq {

/// Raw option identifiers (values match libzmq where an equivalent exists).
enum class option_id : int {
    subscribe = 6,
    unsubscribe = 7,
    rcvtimeo = 27,
    sndtimeo = 28,
    linger = 17,
    reconnect_ivl = 18,
    reconnect_ivl_max = 21,
    maxmsgsize = 22,
    sndhwm = 23,
    rcvhwm = 24,
    last_endpoint = 32,
    handshake_ivl = 66,
    /// mq-specific: advertise this ZMTP 3.x minor version (default 1). Setting 0
    /// forces the ZMTP 3.0 legacy subscription format; mainly for interop tests.
    zmtp_minor = 1000,
};

/// Typed option tags: sock.set(mq::opt::sndhwm, 0); sock.get(mq::opt::last_endpoint).
namespace opt {

template <option_id Id, class T>
struct option_tag {
    static constexpr option_id id = Id;
    using value_type = T;
};

inline constexpr option_tag<option_id::subscribe, std::string_view> subscribe{};
inline constexpr option_tag<option_id::unsubscribe, std::string_view> unsubscribe{};
inline constexpr option_tag<option_id::rcvtimeo, int> rcvtimeo{};
inline constexpr option_tag<option_id::sndtimeo, int> sndtimeo{};
inline constexpr option_tag<option_id::linger, int> linger{};
inline constexpr option_tag<option_id::reconnect_ivl, int> reconnect_ivl{};
inline constexpr option_tag<option_id::reconnect_ivl_max, int> reconnect_ivl_max{};
inline constexpr option_tag<option_id::maxmsgsize, std::int64_t> maxmsgsize{};
inline constexpr option_tag<option_id::sndhwm, int> sndhwm{};
inline constexpr option_tag<option_id::rcvhwm, int> rcvhwm{};
inline constexpr option_tag<option_id::last_endpoint, std::string> last_endpoint{};
inline constexpr option_tag<option_id::handshake_ivl, int> handshake_ivl{};
inline constexpr option_tag<option_id::zmtp_minor, int> zmtp_minor{};

} // namespace opt
} // namespace mq
