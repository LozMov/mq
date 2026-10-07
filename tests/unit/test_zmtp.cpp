#include <gtest/gtest.h>

#include <cstring>
#include <random>
#include <string>
#include <vector>

#include "mq/message.hpp"
#include "zmtp/decoder.hpp"
#include "zmtp/protocol.hpp"

using namespace mq::detail::zmtp;
using mq::message;
using mq::detail::msg_access;

namespace {
using bytes = std::vector<unsigned char>;

void append_frame(bytes& out, std::uint8_t flags, const std::string& body) {
    unsigned char hdr[max_header_size];
    const auto hl = encode_header(hdr, flags, body.size());
    out.insert(out.end(), hdr, hdr + hl);
    out.insert(out.end(), body.begin(), body.end());
}

struct Decoded {
    std::string body;
    bool more;
    bool command;
};

/// Feeds `stream` to a fresh decoder in chunks chosen by `split`.
std::vector<Decoded> decode_all(const bytes& stream, std::mt19937& rng, std::size_t max_chunk) {
    Decoder d;
    std::vector<Decoded> out;
    std::size_t pos = 0;
    std::uniform_int_distribution<std::size_t> dist(1, max_chunk);
    while (pos < stream.size()) {
        const std::size_t n = std::min(dist(rng), stream.size() - pos);
        const unsigned char* p = stream.data() + pos;
        const unsigned char* end = p + n;
        while (p < end) {
            message m;
            auto r = d.decode(p, end, m);
            EXPECT_NE(r, Decoder::Result::error) << d.error();
            if (r == Decoder::Result::frame)
                out.push_back({m.to_string(), m.more(), msg_access::is_command(m)});
            else
                break;
        }
        pos += n;
    }
    return out;
}
} // namespace

TEST(Zmtp, HeaderShortAndLongBoundary) {
    unsigned char h[9];
    EXPECT_EQ(encode_header(h, 0, 255), 2u);
    EXPECT_EQ(h[0], 0x00);
    EXPECT_EQ(h[1], 0xFF);
    EXPECT_EQ(encode_header(h, flag_more, 256), 9u);
    EXPECT_EQ(h[0], flag_more | flag_long);
    EXPECT_EQ(h[7], 0x01);
    EXPECT_EQ(h[8], 0x00);
}

TEST(Zmtp, GreetingRoundTrip) {
    std::array<unsigned char, greeting_size> g;
    make_greeting(g, 1);
    EXPECT_EQ(g[0], 0xFF);
    EXPECT_EQ(g[9], 0x7F);
    EXPECT_EQ(g[10], 3);
    EXPECT_EQ(g[11], 1);
    EXPECT_EQ(std::memcmp(&g[12], "NULL\0", 5), 0);
    auto parsed = parse_greeting(g);
    ASSERT_TRUE(parsed);
    EXPECT_EQ(parsed->major, 3);
    EXPECT_EQ(parsed->minor, 1);
    EXPECT_EQ(parsed->mechanism, "NULL");
}

TEST(Zmtp, GreetingAcceptsNonZeroPaddingAndNewerMinor) {
    std::array<unsigned char, greeting_size> g;
    make_greeting(g, 2);
    for (int i = 1; i <= 8; ++i) g[static_cast<std::size_t>(i)] = 0xAB; // libzmq puts a length here
    auto parsed = parse_greeting(g);
    ASSERT_TRUE(parsed);
    EXPECT_EQ(parsed->minor, 2);
}

TEST(Zmtp, GreetingRejects) {
    std::array<unsigned char, greeting_size> g;
    make_greeting(g, 1);
    auto bad = g;
    bad[10] = 2;
    EXPECT_FALSE(parse_greeting(bad)); // ZMTP 2.0
    bad = g;
    std::memcpy(&bad[12], "CURVE", 5);
    EXPECT_FALSE(parse_greeting(bad));
    bad = g;
    bad[0] = 0x00;
    EXPECT_FALSE(parse_greeting(bad));
}

TEST(Zmtp, DecoderRandomSplitsMatchWholeStream) {
    std::mt19937 rng(12345);
    bytes stream;
    std::vector<Decoded> expected;
    std::uniform_int_distribution<int> size_dist(0, 2000);
    for (int i = 0; i < 300; ++i) {
        std::string body(static_cast<std::size_t>(size_dist(rng)), '\0');
        for (auto& c : body) c = static_cast<char>(rng());
        const bool more = (i % 3) != 2;
        append_frame(stream, more ? flag_more : 0, body);
        expected.push_back({body, more, false});
    }
    std::string cmd = "\x05READY";
    append_frame(stream, flag_command, cmd);
    expected.push_back({cmd, false, true});

    for (std::size_t chunk : {std::size_t{1}, std::size_t{3}, std::size_t{17}, std::size_t{1000}, std::size_t{100000}}) {
        auto got = decode_all(stream, rng, chunk);
        ASSERT_EQ(got.size(), expected.size()) << "chunk " << chunk;
        for (std::size_t i = 0; i < got.size(); ++i) {
            ASSERT_EQ(got[i].body, expected[i].body) << i;
            ASSERT_EQ(got[i].more, expected[i].more) << i;
            ASSERT_EQ(got[i].command, expected[i].command) << i;
        }
    }
}

TEST(Zmtp, DecoderAcceptsLongEncodingOfSmallSize) {
    bytes s = {flag_long, 0, 0, 0, 0, 0, 0, 0, 3, 'a', 'b', 'c'};
    Decoder d;
    const unsigned char* p = s.data();
    message m;
    ASSERT_EQ(d.decode(p, s.data() + s.size(), m), Decoder::Result::frame);
    EXPECT_EQ(m.to_string_view(), "abc");
}

TEST(Zmtp, DecoderRejectsMalformed) {
    auto check = [](bytes s, std::int64_t maxmsg = -1) {
        Decoder d(maxmsg);
        const unsigned char* p = s.data();
        message m;
        Decoder::Result r;
        do {
            r = d.decode(p, s.data() + s.size(), m);
        } while (r == Decoder::Result::frame);
        return r;
    };
    EXPECT_EQ(check({0x08, 0x00}), Decoder::Result::error);                                    // reserved bit
    EXPECT_EQ(check({flag_command | flag_more, 0x00}), Decoder::Result::error);                // command+more
    EXPECT_EQ(check({flag_long, 0x80, 0, 0, 0, 0, 0, 0, 0}), Decoder::Result::error);          // size >= 2^63
    EXPECT_EQ(check({0x00, 0x05, 'a', 'b', 'c', 'd', 'e'}, 4), Decoder::Result::error);        // maxmsgsize
    EXPECT_EQ(check({0x00, 0x05, 'a', 'b', 'c', 'd', 'e'}, 5), Decoder::Result::need_more);
}

TEST(Zmtp, DirectBufferForLargeBodies) {
    const std::size_t size = 100'000;
    bytes header;
    unsigned char hdr[9];
    auto hl = encode_header(hdr, 0, size);
    header.assign(hdr, hdr + hl);
    header.push_back('A'); // first body byte arrives with the header

    Decoder d;
    const unsigned char* p = header.data();
    message m;
    ASSERT_EQ(d.decode(p, header.data() + header.size(), m), Decoder::Result::need_more);
    auto buf = d.direct_buffer(8192);
    ASSERT_EQ(buf.size(), size - 1);
    std::memset(buf.data(), 'B', buf.size());
    ASSERT_EQ(d.direct_advance(buf.size(), m), Decoder::Result::frame);
    ASSERT_EQ(m.size(), size);
    EXPECT_EQ(static_cast<const char*>(m.data())[0], 'A');
    EXPECT_EQ(static_cast<const char*>(m.data())[size - 1], 'B');
}

TEST(Zmtp, ReadyRoundTrip) {
    auto body = make_ready(mq::socket_type::req);
    auto cmd = parse_command(body);
    ASSERT_TRUE(cmd);
    EXPECT_EQ(cmd->name, "READY");
    auto props = parse_properties(cmd->data);
    ASSERT_TRUE(props);
    EXPECT_EQ(find_property(*props, "socket-type"), "REQ"); // case-insensitive
    EXPECT_EQ(find_property(*props, "Identity"), "");
    EXPECT_FALSE(find_property(*props, "X-Unknown"));
}

TEST(Zmtp, ParsePropertiesToleratesUnknownAndRejectsTruncated) {
    bytes d;
    Properties p{{"Socket-Type", "PUB"}, {"X-Custom", std::string(300, 'z')}};
    append_properties(d, p);
    auto parsed = parse_properties(d);
    ASSERT_TRUE(parsed);
    EXPECT_EQ(parsed->size(), 2u);
    d.pop_back();
    EXPECT_FALSE(parse_properties(d));
}

TEST(Zmtp, CompatibilityMatrix) {
    using mq::socket_type;
    EXPECT_TRUE(compatible(socket_type::req, "REP"));
    EXPECT_TRUE(compatible(socket_type::req, "ROUTER"));
    EXPECT_FALSE(compatible(socket_type::req, "REQ"));
    EXPECT_TRUE(compatible(socket_type::rep, "REQ"));
    EXPECT_TRUE(compatible(socket_type::rep, "DEALER"));
    EXPECT_FALSE(compatible(socket_type::rep, "PUB"));
    EXPECT_TRUE(compatible(socket_type::pub, "SUB"));
    EXPECT_TRUE(compatible(socket_type::pub, "XSUB"));
    EXPECT_FALSE(compatible(socket_type::pub, "PUB"));
    EXPECT_TRUE(compatible(socket_type::sub, "PUB"));
    EXPECT_TRUE(compatible(socket_type::sub, "XPUB"));
    EXPECT_FALSE(compatible(socket_type::sub, "REP"));
}
