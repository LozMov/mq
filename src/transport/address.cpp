#include "transport/address.hpp"

#include <arpa/inet.h>
#include <charconv>
#include <cstring>
#include <netdb.h>
#include <netinet/in.h>

#include "mq/error.hpp"

namespace mq::detail {

std::expected<TcpAddress, std::error_code> parse_tcp_endpoint(std::string_view ep, bool for_bind) {
    constexpr std::string_view prefix = "tcp://";
    if (!ep.starts_with(prefix)) return std::unexpected(make_error_code(errc::invalid_endpoint));
    ep.remove_prefix(prefix.size());

    const auto colon = ep.rfind(':');
    if (colon == std::string_view::npos || colon == 0) return std::unexpected(make_error_code(errc::invalid_endpoint));
    std::string_view host = ep.substr(0, colon);
    std::string_view port_s = ep.substr(colon + 1);

    std::uint16_t port = 0;
    if (port_s == "*") {
        if (!for_bind) return std::unexpected(make_error_code(errc::invalid_endpoint));
    } else {
        unsigned v = 0;
        auto [p, ec] = std::from_chars(port_s.data(), port_s.data() + port_s.size(), v);
        if (ec != std::errc{} || p != port_s.data() + port_s.size() || v > 65535 || port_s.empty())
            return std::unexpected(make_error_code(errc::invalid_endpoint));
        if (v == 0 && !for_bind) return std::unexpected(make_error_code(errc::invalid_endpoint));
        port = static_cast<std::uint16_t>(v);
    }

    TcpAddress out;
    if (host == "*") {
        if (!for_bind) return std::unexpected(make_error_code(errc::invalid_endpoint));
        auto* sin = reinterpret_cast<sockaddr_in*>(&out.addr);
        sin->sin_family = AF_INET;
        sin->sin_addr.s_addr = htonl(INADDR_ANY);
        sin->sin_port = htons(port);
        out.len = sizeof(sockaddr_in);
        return out;
    }

    bool bracketed = false;
    if (host.size() >= 2 && host.front() == '[' && host.back() == ']') {
        host = host.substr(1, host.size() - 2);
        bracketed = true;
    }
    if (host.empty()) return std::unexpected(make_error_code(errc::invalid_endpoint));

    std::string host_z(host);
    addrinfo hints{};
    hints.ai_family = bracketed ? AF_INET6 : AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICSERV | (for_bind ? AI_PASSIVE : 0);
    addrinfo* res = nullptr;
    const std::string port_str = std::to_string(port);
    if (::getaddrinfo(host_z.c_str(), port_str.c_str(), &hints, &res) != 0 || !res)
        return std::unexpected(make_error_code(errc::invalid_endpoint));
    // Prefer IPv4 when both are available (matches libzmq's default of ipv6=0).
    const addrinfo* pick = res;
    for (const addrinfo* ai = res; ai; ai = ai->ai_next)
        if (ai->ai_family == AF_INET) {
            pick = ai;
            break;
        }
    std::memcpy(&out.addr, pick->ai_addr, pick->ai_addrlen);
    out.len = pick->ai_addrlen;
    ::freeaddrinfo(res);
    return out;
}

std::string format_tcp_endpoint(const sockaddr* sa) {
    char buf[INET6_ADDRSTRLEN] = {};
    if (sa->sa_family == AF_INET6) {
        const auto* s6 = reinterpret_cast<const sockaddr_in6*>(sa);
        ::inet_ntop(AF_INET6, &s6->sin6_addr, buf, sizeof(buf));
        return "tcp://[" + std::string(buf) + "]:" + std::to_string(ntohs(s6->sin6_port));
    }
    const auto* s4 = reinterpret_cast<const sockaddr_in*>(sa);
    ::inet_ntop(AF_INET, &s4->sin_addr, buf, sizeof(buf));
    return "tcp://" + std::string(buf) + ":" + std::to_string(ntohs(s4->sin_port));
}

} // namespace mq::detail
