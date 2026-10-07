#include "core/pipe.hpp"

namespace mq::detail {

void intrusive_ptr_add_ref(Pipe* p) noexcept { p->add_ref(); }

void intrusive_ptr_release(Pipe* p) noexcept {
    if (p->release_ref()) delete p;
}

} // namespace mq::detail
