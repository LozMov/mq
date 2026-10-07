#pragma once

#include <cstdint>
#include <expected>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <system_error>

namespace mq::detail {

struct TcpAddress {
    sockaddr_storage addr{};
    socklen_t len = 0;

    [[nodiscard]] const sockaddr* sa() const noexcept { return reinterpret_cast<const sockaddr*>(&addr); }
    [[nodiscard]] int family() const noexcept { return addr.ss_family; }
};

/// Parses "tcp://host:port". For bind, host may be "*" and port may be "*"/"0".
/// Host names are resolved synchronously.
std::expected<TcpAddress, std::error_code> parse_tcp_endpoint(std::string_view endpoint, bool for_bind);

/// "tcp://a.b.c.d:port" / "tcp://[v6]:port".
std::string format_tcp_endpoint(const sockaddr* sa);

} // namespace mq::detail
