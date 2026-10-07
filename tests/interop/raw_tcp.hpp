#pragma once

// Minimal blocking TCP client speaking raw ZMTP, for golden wire tests.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>

#include "mq/message.hpp"
#include "zmtp/decoder.hpp"
#include "zmtp/protocol.hpp"

namespace mq::test {

namespace zmtp = mq::detail::zmtp;

class RawZmtp {
public:
    explicit RawZmtp(const std::string& endpoint) {
        // endpoint: tcp://127.0.0.1:port
        const auto colon = endpoint.rfind(':');
        const int port = std::stoi(endpoint.substr(colon + 1));
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in a{};
        a.sin_family = AF_INET;
        a.sin_port = htons(static_cast<std::uint16_t>(port));
        a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        if (::connect(fd_, reinterpret_cast<sockaddr*>(&a), sizeof(a)) < 0) throw std::runtime_error("connect");
        int one = 1;
        ::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    }
    /// Wraps an accepted fd.
    explicit RawZmtp(int fd) : fd_(fd) {}
    ~RawZmtp() {
        if (fd_ >= 0) ::close(fd_);
    }
    RawZmtp(const RawZmtp&) = delete;
    RawZmtp& operator=(const RawZmtp&) = delete;

    void write_all(const void* p, std::size_t n) {
        const auto* c = static_cast<const unsigned char*>(p);
        while (n) {
            const ssize_t w = ::send(fd_, c, n, MSG_NOSIGNAL);
            if (w <= 0) throw std::runtime_error("send");
            c += w;
            n -= static_cast<std::size_t>(w);
        }
    }
    void write_all(const std::vector<unsigned char>& v) { write_all(v.data(), v.size()); }

    /// Reads exactly n bytes (or throws after timeout).
    std::vector<unsigned char> read_exact(std::size_t n, int timeout_ms = 3000) {
        std::vector<unsigned char> out;
        while (out.size() < n) {
            if (!buffered_.empty()) {
                const std::size_t k = std::min(n - out.size(), buffered_.size());
                out.insert(out.end(), buffered_.begin(), buffered_.begin() + static_cast<std::ptrdiff_t>(k));
                buffered_.erase(buffered_.begin(), buffered_.begin() + static_cast<std::ptrdiff_t>(k));
                continue;
            }
            fill(timeout_ms);
        }
        return out;
    }

    /// Sends our greeting (optionally one byte at a time) and returns the peer's.
    zmtp::Greeting handshake_greeting(int minor = 1, bool bytewise = false) {
        std::array<unsigned char, zmtp::greeting_size> g;
        zmtp::make_greeting(g, minor);
        if (bytewise) {
            for (unsigned char c : g) {
                write_all(&c, 1);
                ::usleep(200);
            }
        } else {
            write_all(g.data(), g.size());
        }
        auto peer = read_exact(zmtp::greeting_size);
        peer_greeting.assign(peer.begin(), peer.end());
        auto parsed = zmtp::parse_greeting(std::span<const unsigned char, zmtp::greeting_size>(peer.data(), 64));
        if (!parsed) throw std::runtime_error(parsed.error());
        return *parsed;
    }

    void send_frame(std::uint8_t flags, const void* body, std::size_t n) {
        unsigned char hdr[zmtp::max_header_size];
        const auto hl = zmtp::encode_header(hdr, flags, n);
        write_all(hdr, hl);
        write_all(body, n);
    }
    void send_frame(std::uint8_t flags, const std::string& s) { send_frame(flags, s.data(), s.size()); }
    void send_command(const std::vector<unsigned char>& body) {
        send_frame(zmtp::flag_command, body.data(), body.size());
    }

    /// Next complete frame from the peer.
    message recv_frame(int timeout_ms = 3000) {
        for (;;) {
            if (!buffered_.empty()) {
                const unsigned char* p = buffered_.data();
                message m;
                auto r = decoder_.decode(p, buffered_.data() + buffered_.size(), m);
                buffered_.erase(buffered_.begin(), buffered_.begin() + (p - buffered_.data()));
                if (r == zmtp::Decoder::Result::error) throw std::runtime_error(decoder_.error());
                if (r == zmtp::Decoder::Result::frame) return m;
            }
            fill(timeout_ms);
        }
    }

    std::vector<unsigned char> peer_greeting;

private:
    void fill(int timeout_ms) {
        pollfd p{fd_, POLLIN, 0};
        if (::poll(&p, 1, timeout_ms) <= 0) throw std::runtime_error("timeout");
        unsigned char buf[65536];
        const ssize_t n = ::recv(fd_, buf, sizeof(buf), 0);
        if (n <= 0) throw std::runtime_error("peer closed");
        buffered_.insert(buffered_.end(), buf, buf + n);
    }

    int fd_ = -1;
    std::vector<unsigned char> buffered_;
    zmtp::Decoder decoder_;
};

} // namespace mq::test
