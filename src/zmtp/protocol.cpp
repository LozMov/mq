#include "zmtp/protocol.hpp"

#include <algorithm>
#include <cstring>

namespace mq::detail::zmtp {

namespace {
bool iequals(std::string_view a, std::string_view b) noexcept {
    return a.size() == b.size() && std::equal(a.begin(), a.end(), b.begin(), [](char x, char y) {
               auto lo = [](char c) { return c >= 'A' && c <= 'Z' ? static_cast<char>(c - 'A' + 'a') : c; };
               return lo(x) == lo(y);
           });
}

void put_u32(std::vector<unsigned char>& out, std::uint32_t v) {
    out.push_back(static_cast<unsigned char>(v >> 24));
    out.push_back(static_cast<unsigned char>(v >> 16));
    out.push_back(static_cast<unsigned char>(v >> 8));
    out.push_back(static_cast<unsigned char>(v));
}
} // namespace

void make_greeting(std::span<unsigned char, greeting_size> g, int minor) noexcept {
    std::memset(g.data(), 0, g.size());
    g[0] = 0xFF;
    g[8] = 0x01; // padding; libzmq sends big-endian (identity size + 1) here
    g[9] = 0x7F;
    g[10] = 3;
    g[11] = static_cast<unsigned char>(minor);
    std::memcpy(&g[12], "NULL", 4);
    g[32] = 0; // as-server
}

std::expected<Greeting, std::string> parse_greeting(std::span<const unsigned char, greeting_size> g) {
    if (g[0] != 0xFF || (g[9] & 0x01) == 0) return std::unexpected("bad greeting signature (ZMTP 1.0 peer?)");
    Greeting out;
    out.major = g[10];
    out.minor = g[11];
    if (out.major < 3) return std::unexpected("unsupported ZMTP version " + std::to_string(out.major));
    const auto* mech = reinterpret_cast<const char*>(&g[12]);
    out.mechanism.assign(mech, strnlen(mech, 20));
    if (out.mechanism != "NULL") return std::unexpected("unsupported security mechanism '" + out.mechanism + "'");
    out.as_server = g[32] != 0;
    return out;
}

std::size_t encode_header(unsigned char* out, std::uint8_t flags, std::uint64_t size) noexcept {
    if (size > 255) {
        out[0] = static_cast<unsigned char>(flags | flag_long);
        for (int i = 0; i < 8; ++i) out[1 + i] = static_cast<unsigned char>(size >> (56 - 8 * i));
        return 9;
    }
    out[0] = flags;
    out[1] = static_cast<unsigned char>(size);
    return 2;
}

std::optional<CommandView> parse_command(std::span<const unsigned char> body) noexcept {
    if (body.empty()) return std::nullopt;
    const std::size_t len = body[0];
    if (len == 0 || 1 + len > body.size()) return std::nullopt;
    CommandView v;
    v.name = std::string_view(reinterpret_cast<const char*>(body.data() + 1), len);
    v.data = body.subspan(1 + len);
    return v;
}

void append_command_name(std::vector<unsigned char>& out, std::string_view name) {
    out.push_back(static_cast<unsigned char>(name.size()));
    out.insert(out.end(), name.begin(), name.end());
}

void append_properties(std::vector<unsigned char>& out, const Properties& props) {
    for (const auto& [name, value] : props) {
        out.push_back(static_cast<unsigned char>(name.size()));
        out.insert(out.end(), name.begin(), name.end());
        put_u32(out, static_cast<std::uint32_t>(value.size()));
        out.insert(out.end(), value.begin(), value.end());
    }
}

std::expected<Properties, std::string> parse_properties(std::span<const unsigned char> d) {
    Properties out;
    std::size_t i = 0;
    while (i < d.size()) {
        const std::size_t nlen = d[i++];
        if (nlen == 0 || i + nlen > d.size()) return std::unexpected("malformed property name");
        std::string name(reinterpret_cast<const char*>(d.data() + i), nlen);
        i += nlen;
        if (i + 4 > d.size()) return std::unexpected("malformed property value length");
        const std::uint32_t vlen = (std::uint32_t{d[i]} << 24) | (std::uint32_t{d[i + 1]} << 16) |
                                   (std::uint32_t{d[i + 2]} << 8) | std::uint32_t{d[i + 3]};
        i += 4;
        if (vlen > d.size() - i) return std::unexpected("malformed property value");
        std::string value(reinterpret_cast<const char*>(d.data() + i), vlen);
        i += vlen;
        out.emplace_back(std::move(name), std::move(value));
    }
    return out;
}

std::optional<std::string_view> find_property(const Properties& props, std::string_view name) noexcept {
    for (const auto& [n, v] : props)
        if (iequals(n, name)) return std::string_view(v);
    return std::nullopt;
}

std::vector<unsigned char> make_ready(socket_type type) {
    std::vector<unsigned char> out;
    append_command_name(out, "READY");
    Properties props{{"Socket-Type", std::string(socket_type_name(type))}};
    if (type == socket_type::req) props.emplace_back("Identity", "");
    append_properties(out, props);
    return out;
}

std::vector<unsigned char> make_error(std::string_view reason) {
    std::vector<unsigned char> out;
    append_command_name(out, "ERROR");
    const auto len = std::min<std::size_t>(reason.size(), 255);
    out.push_back(static_cast<unsigned char>(len));
    for (std::size_t i = 0; i < len; ++i) out.push_back(static_cast<unsigned char>(reason[i]));
    return out;
}

bool compatible(socket_type ours, std::string_view peer) noexcept {
    switch (ours) {
    case socket_type::req: return peer == "REP" || peer == "ROUTER";
    case socket_type::rep: return peer == "REQ" || peer == "DEALER";
    case socket_type::pub: return peer == "SUB" || peer == "XSUB";
    case socket_type::sub: return peer == "PUB" || peer == "XPUB";
    }
    return false;
}

} // namespace mq::detail::zmtp
