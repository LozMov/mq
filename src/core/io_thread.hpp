#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <thread>
#include <unordered_map>
#include <vector>

#include "core/mailbox.hpp"
#include "core/reactor.hpp"
#include "util/intrusive_ptr.hpp"

namespace mq::detail {

class ContextImpl;
class IoThread;

/// Base of objects living on an I/O thread (listeners, connecters, engines).
class IoObject : public IoHandler {
public:
    IoObject(IoThread& io, std::uint64_t id) : io_(io), id_(id) {}
    [[nodiscard]] std::uint64_t id() const noexcept { return id_; }
    /// The I/O thread is shutting down. Must eventually call IoThread::remove().
    virtual void stop_requested() = 0;

protected:
    IoThread& io_;
    const std::uint64_t id_;
};

std::uint64_t next_object_id() noexcept;

class IoThread final : public IoHandler {
public:
    IoThread(ContextImpl& ctx, int cpu);
    ~IoThread() override;

    void start();
    /// Ask the thread to exit once its lingering objects are done; join() waits.
    void stop();
    void join();

    /// Run `fn` on this I/O thread (thread-safe).
    void post(std::move_only_function<void()> fn);

    [[nodiscard]] const intrusive_ptr<Mailbox>& mailbox() const noexcept { return mailbox_; }
    [[nodiscard]] Reactor& reactor() noexcept { return reactor_; }
    [[nodiscard]] ContextImpl& context() noexcept { return ctx_; }
    [[nodiscard]] int load() const noexcept { return load_.load(std::memory_order_relaxed); }
    void adjust_load(int delta) noexcept { load_.fetch_add(delta, std::memory_order_relaxed); }

    // ---- I/O-thread-only API ----
    [[nodiscard]] bool stopping() const noexcept { return stopping_; }
    void add(std::unique_ptr<IoObject> obj);
    /// Constructs T(*this, id, args...) and adds it; the caller then starts it.
    template <class T, class... Args>
    T& spawn(std::uint64_t id, Args&&... args) {
        auto obj = std::make_unique<T>(*this, id, std::forward<Args>(args)...);
        T& ref = *obj;
        add(std::move(obj));
        return ref;
    }
    /// Deferred destruction: the object is deleted after the current loop iteration.
    void remove(std::uint64_t id);
    [[nodiscard]] IoObject* find(std::uint64_t id);

private:
    void in_event() override; // mailbox
    void loop();
    void process(Command& cmd);

    ContextImpl& ctx_;
    int cpu_;
    Reactor reactor_;
    intrusive_ptr<Mailbox> mailbox_;
    Reactor::handle_t mailbox_handle_ = nullptr;
    std::unordered_map<std::uint64_t, std::unique_ptr<IoObject>> objects_;
    std::vector<std::unique_ptr<IoObject>> retired_;
    bool stopping_ = false;
    std::atomic<int> load_{0};
    std::thread thread_;
};

} // namespace mq::detail
