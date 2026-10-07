#include "core/context_impl.hpp"

#include <stdexcept>

namespace mq::detail {

ContextImpl::ContextImpl(const context_options& opts) {
    if (opts.io_threads < 1) throw std::invalid_argument("mq::context: io_threads must be >= 1");
    io_threads_.reserve(static_cast<std::size_t>(opts.io_threads));
    for (int i = 0; i < opts.io_threads; ++i) {
        const int cpu = opts.cpu_affinity_base >= 0 ? opts.cpu_affinity_base + i : -1;
        io_threads_.push_back(std::make_unique<IoThread>(*this, cpu));
    }
    for (auto& t : io_threads_) t->start();
}

ContextImpl::~ContextImpl() {
    for (auto& t : io_threads_) t->stop();
    for (auto& t : io_threads_) t->join();
}

IoThread& ContextImpl::choose_io_thread() {
    IoThread* best = io_threads_.front().get();
    for (auto& t : io_threads_)
        if (t->load() < best->load()) best = t.get();
    return *best;
}

bool ContextImpl::register_socket(Mailbox* mb) {
    std::lock_guard lk(sockets_mutex_);
    if (is_shutdown()) return false;
    sockets_.insert(mb);
    return true;
}

void ContextImpl::unregister_socket(Mailbox* mb) {
    std::lock_guard lk(sockets_mutex_);
    sockets_.erase(mb);
}

void ContextImpl::shutdown() {
    std::lock_guard lk(sockets_mutex_);
    if (shutdown_.exchange(true, std::memory_order_acq_rel)) return;
    for (Mailbox* mb : sockets_) mb->send(Command{Command::Type::stop, {}, {}});
}

} // namespace mq::detail
