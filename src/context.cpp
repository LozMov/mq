#include "mq/context.hpp"

#include "core/context_impl.hpp"

namespace mq {

context::context(int io_threads) : context(context_options{io_threads, -1}) {}

context::context(const context_options& opts) : impl_(std::make_shared<detail::ContextImpl>(opts)) {}

context::~context() {
    if (impl_) impl_->shutdown();
}

void context::shutdown() {
    if (impl_) impl_->shutdown();
}

} // namespace mq
