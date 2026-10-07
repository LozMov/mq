#pragma once

#include <cstdint>
#include <span>
#include <string_view>
#include <vector>

#include "socket/fq.hpp"
#include "socket/socket_base.hpp"
#include "socket/trie.hpp"

namespace mq::detail {

class Pub final : public SocketBase {
public:
    explicit Pub(std::shared_ptr<ContextImpl> ctx) : SocketBase(std::move(ctx), socket_type::pub) {}

protected:
    void xattach(Pipe* p) override;
    std::error_code xsend(message& m) override;
    std::error_code xrecv(message& m) override;
    bool xhas_in() override { return false; }
    bool xhas_out() override { return true; }
    void xread_activated(Pipe* p) override;
    void xwrite_activated(Pipe*) override {}
    void xterminated(Pipe* p) override;

private:
    void read_subscriptions(Pipe* p);
    void add_subscription(std::span<const unsigned char> topic, Pipe* p);
    void remove_subscription(std::span<const unsigned char> topic, Pipe* p);

    Trie<std::vector<Pipe*>> subs_;
    std::vector<Pipe*> all_;
    std::vector<Pipe*> matched_; ///< recipients of the message being sent
    std::uint64_t gen_ = 0;
    bool more_ = false;
};

class Sub final : public SocketBase {
public:
    explicit Sub(std::shared_ptr<ContextImpl> ctx) : SocketBase(std::move(ctx), socket_type::sub) {}

protected:
    void xattach(Pipe* p) override;
    std::error_code xsend(message& m) override;
    std::error_code xrecv(message& m) override;
    bool xhas_in() override;
    bool xhas_out() override { return false; }
    void xread_activated(Pipe* p) override;
    void xwrite_activated(Pipe*) override {}
    void xterminated(Pipe* p) override;
    std::error_code xsetopt(option_id id, const void* data, std::size_t size) override;
    [[nodiscard]] intrusive_ptr<SubscriptionSet> subscription_set() const override { return shared_; }

private:
    void send_to_all(std::string_view topic, bool subscribe);
    bool matches(const message& m);
    bool fetch_matching(message& out);

    FairQueue fq_;
    Trie<std::uint32_t> filter_; ///< refcounted local subscriptions
    intrusive_ptr<SubscriptionSet> shared_ = make_intrusive<SubscriptionSet>();
    std::vector<Pipe*> out_;
    message prefetched_;
    bool has_prefetched_ = false;
    bool more_ = false;
};

} // namespace mq::detail
