#pragma once

#include <mutex>
#include <set>
#include <string>
#include <vector>

#include "util/intrusive_ptr.hpp"

namespace mq::detail {

/// Active topics of a SUB socket, shared with its engines so that a freshly
/// handshaken connection can announce them from the I/O thread without
/// waiting for the user thread to process the attach.
class SubscriptionSet : public RefCounted {
public:
    void add(const std::string& t) {
        std::lock_guard lk(m_);
        topics_.insert(t);
    }
    void remove(const std::string& t) {
        std::lock_guard lk(m_);
        topics_.erase(t);
    }
    [[nodiscard]] std::vector<std::string> snapshot() const {
        std::lock_guard lk(m_);
        return {topics_.begin(), topics_.end()};
    }

private:
    mutable std::mutex m_;
    std::set<std::string> topics_;
};

} // namespace mq::detail
