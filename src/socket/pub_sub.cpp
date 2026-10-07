#include "socket/pub_sub.hpp"

#include <algorithm>
#include <iterator>
#include <string>

#include "mq/error.hpp"

namespace mq::detail {

using access = msg_access;

namespace {
std::span<const unsigned char> as_bytes(const message& m) noexcept {
    return {static_cast<const unsigned char*>(m.data()), m.size()};
}
void erase_value(std::vector<Pipe*>& v, Pipe* p) {
    if (auto it = std::find(v.begin(), v.end(), p); it != v.end()) {
        *it = v.back();
        v.pop_back();
    }
}
} // namespace

// ===================================================================== PUB

void Pub::xattach(Pipe* p) {
    all_.push_back(p);
    read_subscriptions(p);
}

void Pub::xread_activated(Pipe* p) { read_subscriptions(p); }

void Pub::read_subscriptions(Pipe* p) {
    message m;
    while (p->sock_read(m)) {
        auto data = as_bytes(m);
        if (access::is_subscribe(m)) {
            add_subscription(data, p);
        } else if (access::is_cancel(m)) {
            remove_subscription(data, p);
        } else if (!m.more() && !data.empty() && (data[0] == 0 || data[0] == 1)) {
            // ZMTP 3.0 style: 0x01/0x00 + topic.
            if (data[0] == 1)
                add_subscription(data.subspan(1), p);
            else
                remove_subscription(data.subspan(1), p);
        }
        // Anything else sent to a PUB is dropped.
    }
    if (p->peer_gone) finalize_pipe(p);
}

void Pub::add_subscription(std::span<const unsigned char> topic, Pipe* p) {
    auto& pipes = subs_[topic];
    if (std::find(pipes.begin(), pipes.end(), p) == pipes.end()) pipes.push_back(p);
}

void Pub::remove_subscription(std::span<const unsigned char> topic, Pipe* p) {
    if (auto* pipes = subs_.find(topic)) {
        erase_value(*pipes, p);
        if (pipes->empty()) subs_.prune([](const std::vector<Pipe*>& v) { return v.empty(); });
    }
}

void Pub::xterminated(Pipe* p) {
    erase_value(all_, p);
    erase_value(matched_, p);
    subs_.for_each([p](std::string_view, std::vector<Pipe*>& v) { erase_value(v, p); });
    subs_.prune([](const std::vector<Pipe*>& v) { return v.empty(); });
}

std::error_code Pub::xsend(message& m) {
    if (!more_) {
        // First frame decides the recipients for the whole message.
        ++gen_;
        matched_.clear();
        subs_.match(as_bytes(m), [this](std::vector<Pipe*>& pipes) {
            for (Pipe* p : pipes) {
                if (p->match_gen != gen_) {
                    p->match_gen = gen_;
                    matched_.push_back(p);
                }
            }
            return true;
        });
        // Subscribers at their HWM miss this message (PUB never blocks).
        std::erase_if(matched_, [](Pipe* p) { return !p->sock_check_write(false); });
    }
    more_ = m.more();

    const std::size_t n = matched_.size();
    if (n == 0) {
        m = message();
    } else {
        if (n > 1) access::add_refs(m, static_cast<std::uint32_t>(n - 1)); // one atomic op for the fan-out
        for (std::size_t i = 0; i + 1 < n; ++i) matched_[i]->sock_write(access::shallow_copy(m));
        matched_[n - 1]->sock_write(std::move(m));
    }
    if (!more_)
        for (Pipe* p : matched_) p->sock_flush();
    return {};
}

std::error_code Pub::xrecv(message&) { return errc::not_supported; }

// ===================================================================== SUB

void Sub::xattach(Pipe* p) {
    fq_.attach(p);
    out_.push_back(p);
    // The engine already announced the subscriptions active at handshake time;
    // send only what changed since (cancel first, then new subscriptions).
    std::vector<std::string> announced = std::move(p->sub_snapshot);
    std::sort(announced.begin(), announced.end());
    std::vector<std::string> current;
    filter_.for_each([&](std::string_view topic, std::uint32_t& count) {
        if (count) current.emplace_back(topic);
    });
    std::sort(current.begin(), current.end());
    bool any_sent = false;
    auto emit = [&](const std::string& topic, bool subscribe) {
        message m(topic);
        if (subscribe)
            access::set_subscribe(m);
        else
            access::set_cancel(m);
        p->sock_write(std::move(m));
        any_sent = true;
    };
    std::vector<std::string> diff;
    std::set_difference(announced.begin(), announced.end(), current.begin(), current.end(), std::back_inserter(diff));
    for (const auto& t : diff) emit(t, false);
    diff.clear();
    std::set_difference(current.begin(), current.end(), announced.begin(), announced.end(), std::back_inserter(diff));
    for (const auto& t : diff) emit(t, true);
    if (any_sent) p->sock_flush();
}

void Sub::xread_activated(Pipe* p) { fq_.activated(p); }

void Sub::xterminated(Pipe* p) {
    fq_.terminated(p);
    erase_value(out_, p);
}

void Sub::send_to_all(std::string_view topic, bool subscribe) {
    for (Pipe* p : out_) {
        message m(topic);
        if (subscribe)
            access::set_subscribe(m);
        else
            access::set_cancel(m);
        p->sock_write(std::move(m)); // subscriptions bypass the HWM
        p->sock_flush();
    }
}

std::error_code Sub::xsetopt(option_id id, const void* data, std::size_t size) {
    if (id != option_id::subscribe && id != option_id::unsubscribe) return errc::invalid_option;
    const std::string_view topic(static_cast<const char*>(data), size);
    const std::span<const unsigned char> key(static_cast<const unsigned char*>(data), size);
    if (id == option_id::subscribe) {
        if (++filter_[key] == 1) {
            shared_->add(std::string(topic));
            send_to_all(topic, true);
        }
    } else {
        std::uint32_t* count = filter_.find(key);
        if (!count || *count == 0) return {}; // not subscribed: no-op, like libzmq
        if (--*count == 0) {
            filter_.prune([](std::uint32_t c) { return c == 0; });
            shared_->remove(std::string(topic));
            send_to_all(topic, false);
        }
    }
    return {};
}

bool Sub::matches(const message& m) {
    bool found = false;
    filter_.match(as_bytes(m), [&](std::uint32_t& count) {
        if (count) found = true;
        return !found;
    });
    return found;
}

bool Sub::fetch_matching(message& out) {
    for (;;) {
        if (!fq_.recv(out, nullptr, *this)) return false;
        if (matches(out)) return true;
        // Not for us: drop the rest of the multipart (all frames are present).
        while (out.more() && fq_.recv(out, nullptr, *this)) {
        }
    }
}

std::error_code Sub::xrecv(message& m) {
    if (has_prefetched_) {
        m = std::move(prefetched_);
        has_prefetched_ = false;
        more_ = m.more();
        return {};
    }
    if (more_) { // continuation frames of an accepted message
        if (!fq_.recv(m, nullptr, *this)) return errc::again;
        more_ = m.more();
        return {};
    }
    if (!fetch_matching(m)) return errc::again;
    more_ = m.more();
    return {};
}

bool Sub::xhas_in() {
    if (more_ || has_prefetched_) return true;
    if (!fetch_matching(prefetched_)) return false;
    has_prefetched_ = true;
    return true;
}

std::error_code Sub::xsend(message&) { return errc::not_supported; }

} // namespace mq::detail
