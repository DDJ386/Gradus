#pragma once

#include <cstdint>
namespace star {

class GradusRWKey { // TODO
  public:

  private:
    /*
     * A bitvec is a 64-bit word.
     *
     * [ table id (5) ] | partition id (32) | unused bit (14) |
     *   write lock request bit (1) | read lock request bit (1)
     *   write lock bit(1) | read lock bit (1) | local index read (1)  ]
     *
     *
     * local index read  is set when the read is from a local read only index.
     * write lock bit is set when a write lock is acquired.
     * read lock bit is set when a read lock is acquired.
     * write lock request bit is set when a write lock request is needed.
     * read lock request bit is set when a read lock request is needed.
     *
     */
    [[maybe_unused]] uint64_t bitvec = 0;

    static constexpr uint64_t TABLE_ID_MASK = 0x1f;
    static constexpr uint64_t TABLE_ID_OFFSET = 57;

    static constexpr uint64_t GRANULE_ID_MASK = 0x3ffff;
    static constexpr uint64_t GRANULE_ID_OFFSET = 39;

    static constexpr uint64_t PARTITION_ID_MASK = 0xfffff;
    static constexpr uint64_t PARTITION_ID_OFFSET = 19;

    static constexpr uint64_t WRITE_LOCK_REQUEST_BIT_MASK = 0x1;
    static constexpr uint64_t WRITE_LOCK_REQUEST_BIT_OFFSET = 4;

    static constexpr uint64_t READ_LOCK_REQUEST_BIT_MASK = 0x1;
    static constexpr uint64_t READ_LOCK_REQUEST_BIT_OFFSET = 3;

    static constexpr uint64_t WRITE_LOCK_BIT_MASK = 0x1;
    static constexpr uint64_t WRITE_LOCK_BIT_OFFSET = 2;

    static constexpr uint64_t READ_LOCK_BIT_MASK = 0x1;
    static constexpr uint64_t READ_LOCK_BIT_OFFSET = 1;

    static constexpr uint64_t LOCAL_INDEX_READ_BIT_MASK = 0x1;
    static constexpr uint64_t LOCAL_INDEX_READ_BIT_OFFSET = 0;
};
} // namespace star