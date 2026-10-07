#pragma once

#include <string>
#include <system_error>

namespace mq {

/// Library-specific error conditions. OS errors (EADDRINUSE, ECONNREFUSED, ...)
/// are reported with std::system_category instead.
enum class errc : int {
    again = 1,          ///< operation would block (dontwait, or a timeout expired)
    fsm,                ///< operation not valid in the socket's current state (REQ/REP)
    terminated,         ///< the owning context was shut down
    not_supported,      ///< operation not supported by this socket type
    invalid_endpoint,   ///< malformed endpoint string or unsupported transport
    invalid_option,     ///< unknown option or bad option value
    protocol,           ///< ZMTP protocol violation
    closed,             ///< socket already closed
};

const std::error_category& error_category() noexcept;

inline std::error_code make_error_code(errc e) noexcept {
    return {static_cast<int>(e), error_category()};
}

/// Thrown by setup operations (bind, connect, set) on failure.
class error : public std::system_error {
public:
    using std::system_error::system_error;
};

[[noreturn]] void throw_error(std::error_code ec, const char* what);

} // namespace mq

template <>
struct std::is_error_code_enum<mq::errc> : std::true_type {};
