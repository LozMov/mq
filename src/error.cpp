#include "mq/error.hpp"

namespace mq {

namespace {
class category final : public std::error_category {
public:
    const char* name() const noexcept override { return "mq"; }
    std::string message(int ev) const override {
        switch (static_cast<errc>(ev)) {
        case errc::again: return "resource temporarily unavailable";
        case errc::fsm: return "operation cannot be accomplished in current state";
        case errc::terminated: return "context was terminated";
        case errc::not_supported: return "operation not supported by socket type";
        case errc::invalid_endpoint: return "invalid endpoint";
        case errc::invalid_option: return "invalid option or option value";
        case errc::protocol: return "protocol error";
        case errc::closed: return "socket is closed";
        }
        return "unknown mq error";
    }
};
} // namespace

const std::error_category& error_category() noexcept {
    static const category c;
    return c;
}

void throw_error(std::error_code ec, const char* what) { throw error(ec, what); }

} // namespace mq
