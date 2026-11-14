#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>

// Per-thread pool behind detail::alloc_body/free_body (declared in mq/message.hpp).
//
// Message bodies are typically allocated on one thread and freed on another
// (user thread -> I/O thread on send, the reverse on receive), which makes
// glibc malloc serialise on arena locks. Here every block remembers the heap
// that created it; a free from another thread pushes the block onto that
// heap's lock-free `remote` stack, and the owner takes the whole stack back
// when its local free list runs dry.

namespace mq::detail::pool {

inline constexpr std::size_t header_size = 16;           ///< owner + size class, before the payload
inline constexpr std::size_t max_block = std::size_t{128} << 10; ///< larger blocks go to malloc
inline constexpr std::size_t cache_bytes = std::size_t{8} << 20; ///< per-heap cap on cached blocks
inline constexpr std::uint32_t num_classes = 1 + (17 - 6) * 4;  ///< 64 B, then 4 classes per power of two
inline constexpr std::uint32_t large_class = num_classes;

/// Size class of a block of `total` bytes (header included), total <= max_block.
constexpr std::uint32_t class_of(std::size_t total) noexcept {
    if (total <= 64) return 0;
    const unsigned e = static_cast<unsigned>(std::bit_width(total - 1)) - 1; // 2^e < total <= 2^(e+1)
    const auto sub = static_cast<std::uint32_t>(((total - 1) >> (e - 2)) & 3);
    return 1 + (e - 6) * 4 + sub;
}

constexpr std::size_t class_size(std::uint32_t cls) noexcept {
    if (cls == 0) return 64;
    const unsigned e = 6 + (cls - 1) / 4;
    return std::size_t{5 + (cls - 1) % 4} << (e - 2);
}

static_assert(class_size(class_of(65)) == 80 && class_size(class_of(128)) == 128 && class_size(class_of(129)) == 160);
static_assert(class_size(num_classes - 1) == max_block && class_of(max_block) == num_classes - 1);

} // namespace mq::detail::pool
