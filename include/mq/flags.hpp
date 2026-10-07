#pragma once

#include <type_traits>

namespace mq {

enum class send_flags : int {
    none = 0,
    dontwait = 1,
    sndmore = 2,
};

enum class recv_flags : int {
    none = 0,
    dontwait = 1,
};

/// poll() / socket::events() readiness bits (same values as POLLIN/POLLOUT).
enum class poll_events : short {
    none = 0,
    pollin = 1,
    pollout = 4,
    pollerr = 8,
};

template <class E>
concept flag_enum = std::is_same_v<E, send_flags> || std::is_same_v<E, recv_flags> ||
                    std::is_same_v<E, poll_events>;

template <flag_enum E>
constexpr E operator|(E a, E b) noexcept {
    using U = std::underlying_type_t<E>;
    return static_cast<E>(static_cast<U>(a) | static_cast<U>(b));
}
template <flag_enum E>
constexpr E operator&(E a, E b) noexcept {
    using U = std::underlying_type_t<E>;
    return static_cast<E>(static_cast<U>(a) & static_cast<U>(b));
}
template <flag_enum E>
constexpr E& operator|=(E& a, E b) noexcept { return a = a | b; }
template <flag_enum E>
constexpr bool any(E e) noexcept { return static_cast<std::underlying_type_t<E>>(e) != 0; }

} // namespace mq
