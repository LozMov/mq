#pragma once

#include <cstdint>
#include <functional>

#include "util/intrusive_ptr.hpp"

namespace mq::detail {

class Pipe;
void intrusive_ptr_add_ref(Pipe* p) noexcept;
void intrusive_ptr_release(Pipe* p) noexcept;

/// Inter-thread command. Hot-path commands (activate_*) carry only a pipe
/// reference; rare setup commands carry a closure executed on the target thread.
struct Command {
    enum class Type : std::uint8_t {
        activate_read,  ///< the pipe direction read by the target has new data
        activate_write, ///< the pipe direction written by the target has room again
        pipe_term,      ///< the other end of the pipe went away
        attach,         ///< (socket) a new, handshaken pipe is ready
        call,           ///< run `fn` on the target thread
        stop,           ///< (I/O thread) shut down; (socket) context terminated
    };

    Type type = Type::call;
    intrusive_ptr<Pipe> pipe;
    std::move_only_function<void()> fn;
};

} // namespace mq::detail
