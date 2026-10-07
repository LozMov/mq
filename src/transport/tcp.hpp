#pragma once

namespace mq::detail {

/// TCP_NODELAY and friends on a freshly connected/accepted socket.
void tune_tcp_socket(int fd) noexcept;

} // namespace mq::detail
