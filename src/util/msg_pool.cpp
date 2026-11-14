#include "util/msg_pool.hpp"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdlib>
#include <limits>
#include <mutex>
#include <utility>

#include "mq/message.hpp"
#include "util/cacheline.hpp"

#if defined(__SANITIZE_ADDRESS__)
#include <sanitizer/asan_interface.h>
#define MQ_POISON(p, n) ASAN_POISON_MEMORY_REGION(p, n)
#define MQ_UNPOISON(p, n) ASAN_UNPOISON_MEMORY_REGION(p, n)
#else
#define MQ_POISON(p, n) ((void)(p), (void)(n))
#define MQ_UNPOISON(p, n) ((void)(p), (void)(n))
#endif

namespace mq::detail {

#if MQ_MESSAGE_POOL

using namespace pool;

namespace {

struct Heap;

/// While cached, `next` overlays the first payload word.
struct Block {
    Heap* owner; ///< nullptr for large blocks
    std::uint32_t cls;
    std::uint32_t pad;
    Block* next;
};
static_assert(offsetof(Block, next) == header_size);

void* payload(Block* b) noexcept { return reinterpret_cast<unsigned char*>(b) + header_size; }
Block* block_of(void* p) noexcept { return reinterpret_cast<Block*>(static_cast<unsigned char*>(p) - header_size); }

// ASan: a cached block keeps only its header and link word addressable; an
// allocated one only its header and the requested bytes (the class slack stays
// poisoned), so overflows and use-after-free are still caught.
void poison_cached(Block* b) noexcept {
    MQ_UNPOISON(&b->next, sizeof(Block*));
    MQ_POISON(b + 1, class_size(b->cls) - sizeof(Block));
}
void unpoison_allocated(Block* b, std::size_t n) noexcept {
    MQ_UNPOISON(payload(b), n);
    MQ_POISON(static_cast<unsigned char*>(payload(b)) + n, class_size(b->cls) - header_size - n);
}

struct Heap {
    std::array<Block*, num_classes> lists{};
    std::size_t cached = 0; ///< bytes in `lists`
    Heap* next_orphan = nullptr;
    alignas(cacheline_size) std::atomic<Block*> remote{nullptr}; ///< pushed by other threads

    void push_local(Block* b) noexcept {
        const std::size_t size = class_size(b->cls);
        if (cached + size > cache_bytes) {
            MQ_UNPOISON(b, size);
            std::free(b);
            return;
        }
        poison_cached(b);
        b->next = lists[b->cls];
        lists[b->cls] = b;
        cached += size;
    }

    void push_remote(Block* b) noexcept {
        poison_cached(b); // before publishing: the owner may reuse it right away
        Block* head = remote.load(std::memory_order_relaxed);
        do {
            b->next = head;
        } while (!remote.compare_exchange_weak(head, b, std::memory_order_release, std::memory_order_relaxed));
    }

    void collect() noexcept {
        for (Block* b = remote.exchange(nullptr, std::memory_order_acquire); b;) {
            Block* next = b->next;
            push_local(b);
            b = next;
        }
    }

    Block* pop(std::uint32_t cls) noexcept {
        Block* b = lists[cls];
        if (!b) {
            collect();
            if (!(b = lists[cls])) return nullptr;
        }
        lists[cls] = b->next;
        cached -= class_size(cls);
        return b;
    }
};

/// Heaps are never freed: a block may be returned to its heap long after the
/// owning thread exited. Abandoned heaps are handed to the next new thread.
struct Orphans {
    std::mutex mutex;
    Heap* head = nullptr;
};
Orphans& orphans() {
    static auto* o = new Orphans;
    return *o;
}

thread_local Heap* tls_heap = nullptr;
thread_local bool tls_dead = false; ///< thread-local destructors already ran

struct HeapGuard {
    ~HeapGuard() {
        tls_dead = true;
        Heap* h = std::exchange(tls_heap, nullptr);
        if (!h) return;
        auto& o = orphans();
        std::lock_guard lock(o.mutex);
        h->next_orphan = o.head;
        o.head = h;
    }
};

Heap* this_thread_heap() {
    if (Heap* h = tls_heap) return h;
    if (tls_dead) return nullptr;
    thread_local HeapGuard guard;
    Heap* h = nullptr;
    {
        auto& o = orphans();
        std::lock_guard lock(o.mutex);
        if ((h = o.head)) o.head = h->next_orphan;
    }
    if (!h) h = new Heap;
    return tls_heap = h;
}

} // namespace

void* alloc_body(std::size_t size) noexcept {
    if (size > std::numeric_limits<std::size_t>::max() - header_size) return nullptr;
    const std::size_t total = size + header_size;
    Heap* h = total <= max_block ? this_thread_heap() : nullptr;
    Block* b;
    if (h) {
        const std::uint32_t cls = class_of(total);
        if (!(b = h->pop(cls))) {
            if (!(b = static_cast<Block*>(std::malloc(class_size(cls))))) return nullptr;
            b->owner = h;
            b->cls = cls;
        }
        unpoison_allocated(b, size);
    } else {
        if (!(b = static_cast<Block*>(std::malloc(total)))) return nullptr;
        b->owner = nullptr;
        b->cls = large_class;
    }
    return payload(b);
}

void free_body(void* p) noexcept {
    if (!p) return;
    Block* b = block_of(p);
    Heap* owner = b->owner;
    if (!owner)
        std::free(b);
    else if (owner == tls_heap)
        owner->push_local(b);
    else
        owner->push_remote(b);
}

#else // !MQ_MESSAGE_POOL

void* alloc_body(std::size_t size) noexcept { return std::malloc(size); }
void free_body(void* p) noexcept { std::free(p); }

#endif

} // namespace mq::detail
