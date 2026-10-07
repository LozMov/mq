#include "core/io_thread.hpp"

#include <pthread.h>
#include <sched.h>

#include "core/pipe.hpp"
#include "zmtp/engine.hpp"

namespace mq::detail {

std::uint64_t next_object_id() noexcept {
    static std::atomic<std::uint64_t> next{1};
    return next.fetch_add(1, std::memory_order_relaxed);
}

IoThread::IoThread(ContextImpl& ctx, int cpu) : ctx_(ctx), cpu_(cpu), mailbox_(make_intrusive<Mailbox>()) {
    mailbox_handle_ = reactor_.add_fd(mailbox_->fd(), this);
    reactor_.set_pollin(mailbox_handle_);
}

IoThread::~IoThread() {
    join();
    // Drop any commands still queued (they may hold pipe references).
    mailbox_->close();
    Command cmd;
    while (mailbox_->drain(cmd)) {
    }
}

void IoThread::start() {
    thread_ = std::thread([this] {
        pthread_setname_np(pthread_self(), "mq/io");
        if (cpu_ >= 0) {
            cpu_set_t set;
            CPU_ZERO(&set);
            CPU_SET(cpu_, &set);
            pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
        }
        loop();
    });
}

void IoThread::stop() { mailbox_->send(Command{Command::Type::stop, {}, {}}); }

void IoThread::join() {
    if (thread_.joinable()) thread_.join();
}

void IoThread::post(std::move_only_function<void()> fn) {
    mailbox_->send(Command{Command::Type::call, {}, std::move(fn)});
}

void IoThread::add(std::unique_ptr<IoObject> obj) {
    const auto id = obj->id();
    objects_.emplace(id, std::move(obj));
}

void IoThread::remove(std::uint64_t id) {
    auto it = objects_.find(id);
    if (it == objects_.end()) return;
    retired_.push_back(std::move(it->second));
    objects_.erase(it);
}

IoObject* IoThread::find(std::uint64_t id) {
    auto it = objects_.find(id);
    return it == objects_.end() ? nullptr : it->second.get();
}

void IoThread::in_event() {
    mailbox_->on_fd_ready();
    Command cmd;
    while (mailbox_->recv(cmd, 0)) process(cmd);
}

void IoThread::process(Command& cmd) {
    switch (cmd.type) {
    case Command::Type::activate_read:
        if (Engine* e = cmd.pipe->eng_end) e->restart_output();
        break;
    case Command::Type::activate_write:
        if (Engine* e = cmd.pipe->eng_end) e->restart_input();
        break;
    case Command::Type::pipe_term:
        if (Engine* e = cmd.pipe->eng_end) e->socket_closed(cmd.pipe->linger);
        break;
    case Command::Type::call:
        cmd.fn();
        break;
    case Command::Type::stop: {
        stopping_ = true;
        std::vector<IoObject*> objs;
        objs.reserve(objects_.size());
        for (auto& [id, o] : objects_) objs.push_back(o.get());
        for (IoObject* o : objs) o->stop_requested();
        break;
    }
    case Command::Type::attach:
        break; // not used on I/O threads
    }
    cmd.pipe.reset();
    cmd.fn = nullptr;
}

void IoThread::loop() {
    while (!(stopping_ && objects_.empty())) {
        reactor_.run_once();
        retired_.clear();
    }
    retired_.clear();
    reactor_.rm_fd(mailbox_handle_);
}

} // namespace mq::detail
