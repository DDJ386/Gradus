#pragma once

#include "protocol/Gradus/GradusHelper.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>

namespace star {

// Process-local replicas. Shared offsets always address the SWCC backing row.
// Arena mode uses per-thread 2 MiB bump chunks and retains chunks until exit.
struct alignas(std::max_align_t) GradusReplica {
    static constexpr uint64_t arena_magic = 0x47524152454e4131ULL;
    static constexpr size_t arena_chunk_bytes = 2 * 1024 * 1024;

    void* backing;
    size_t size;
    uint64_t allocator;

    struct ArenaState {
        std::byte* next = nullptr;
        size_t remaining = 0;
    };

    static ArenaState& thread_arena() {
        static thread_local ArenaState state;
        return state;
    }

    static void* allocate(size_t bytes, void* backing) {
        const auto allocation_size = sizeof(GradusReplica) + bytes;
        GradusReplica* header = nullptr;
        if (!SwccRegion::replica_arena) {
            header = static_cast<GradusReplica*>(std::malloc(allocation_size));
            CHECK(header != nullptr);
            header->allocator = 0;
        } else {
            auto& arena = thread_arena();
            const auto aligned_size = (allocation_size + alignof(std::max_align_t) - 1)
                                      & ~(alignof(std::max_align_t) - 1);
            if (arena.remaining < aligned_size) {
                const auto chunk_size = std::max(arena_chunk_bytes, aligned_size);
                arena.next = static_cast<std::byte*>(std::malloc(chunk_size));
                CHECK(arena.next != nullptr);
                arena.remaining = chunk_size;
            }
            header = reinterpret_cast<GradusReplica*>(arena.next);
            arena.next += aligned_size;
            arena.remaining -= aligned_size;
            header->allocator = arena_magic;
        }
        header->backing = backing;
        header->size = bytes;
        return header + 1;
    }

    static void* acquire(void*& slot, void* src, size_t bytes) {
        if (!slot) {
            slot = allocate(bytes, src);
            if (SwccRegion::flush_proxy) {
                GradusHelper::clflush(src, bytes);
                _mm_mfence();
            }
            // WC reads are weakly ordered with respect to the HWCC ownership word.
            if (SwccRegion::wc) _mm_mfence();
            std::memcpy(slot, src, bytes);
        }
        CHECK_EQ((static_cast<GradusReplica*>(slot) - 1)->backing, src);
        return slot;
    }

    static void publish(void* slot, size_t bytes) {
        CHECK(slot);
        auto* dst = (static_cast<GradusReplica*>(slot) - 1)->backing;
        std::memcpy(dst, slot, bytes);
        if (SwccRegion::flush_proxy) GradusHelper::clflush_no_fence(dst, bytes);
        GradusHelper::sfence();
    }

    template <class Metadata> static void sync_cold(Metadata& metadata) {
        if (!SwccRegion::delayed_writeback || !metadata.is_dirty()) return;
        auto* slot = metadata.get_local_ptr();
        CHECK(slot);
        publish(slot, (static_cast<GradusReplica*>(slot) - 1)->size);
        metadata.clear_dirty();
    }

    static void discard(void*& slot) {
        if (!slot) return;
        auto* header = static_cast<GradusReplica*>(slot) - 1;
        if (header->allocator != arena_magic) std::free(header);
        slot = nullptr;
    }
};

} // namespace star
