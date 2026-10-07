#pragma once

// ZMTP 3.x wire format (RFC 23 / RFC 37) -- pure functions, no I/O.

#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "mq/socket_type.hpp"

namespace mq::detail::zmtp {

inline constexpr std::size_t greeting_size = 64;
inline constexpr std::uint8_t flag_more = 0x01;
inline constexpr std::uint8_t flag_long = 0x02;
inline constexpr std::uint8_t flag_command = 0x04;
inline constexpr std::uint8_t reserved_flags = 0xF8;
inline constexpr std::size_t max_header_size = 9;

// ---- greeting -------------------------------------------------------------

struct Greeting {
    int major = 0;
    int minor = 0;
    std::string mechanism;
    bool as_server = false;
};

/// 64-byte greeting announcing version 3.<minor> with the NULL mechanism.
void make_greeting(std::span<unsigned char, greeting_size> out, int minor) noexcept;

/// Validates a complete peer greeting. Error string describes the problem.
std::expected<Greeting, std::string> parse_greeting(std::span<const unsigned char, greeting_size> in);

// ---- frame headers ----------------------------------------------------------

/// Writes a frame header (flags + 1 or 8 byte size); returns its length.
std::size_t encode_header(unsigned char* out, std::uint8_t flags, std::uint64_t size) noexcept;

// ---- commands & metadata ----------------------------------------------------

struct CommandView {
    std::string_view name;
    std::span<const unsigned char> data;
};

/// Splits a command frame body into name and data.
std::optional<CommandView> parse_command(std::span<const unsigned char> body) noexcept;

/// Appends "<len><name>" to `out`.
void append_command_name(std::vector<unsigned char>& out, std::string_view name);

using Properties = std::vector<std::pair<std::string, std::string>>;

/// Encodes a property list ("<len1>name<len4>value"...).
void append_properties(std::vector<unsigned char>& out, const Properties& props);
std::expected<Properties, std::string> parse_properties(std::span<const unsigned char> data);
/// Case-insensitive lookup.
std::optional<std::string_view> find_property(const Properties& props, std::string_view name) noexcept;

/// Full READY command body for our socket type.
std::vector<unsigned char> make_ready(socket_type type);
/// ERROR command body.
std::vector<unsigned char> make_error(std::string_view reason);

/// Whether a socket of type `ours` may talk to a peer announcing `peer_type`.
bool compatible(socket_type ours, std::string_view peer_type) noexcept;

} // namespace mq::detail::zmtp
