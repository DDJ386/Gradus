#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLMetadata.h"

#include <glog/logging.h>

#include <mutex>

namespace {

template <class Metadata> void check_single_bit_latch() {
    Metadata metadata{true};

    CHECK(metadata.try_lock());
    CHECK(metadata.is_locked());
    CHECK(metadata.is_exclusive_locked());
    CHECK(!metadata.is_shared_locked());
    CHECK(!metadata.try_lock());
    CHECK(!metadata.try_lock_shared());
    metadata.unlock();

    CHECK(!metadata.is_locked());
    CHECK(metadata.try_lock());
    metadata.unlock();
}

void prepare_exclusive_ownership(star::GradusHotOccCold2PLMetadataLocal& metadata) {
    metadata.set_ownership(0);
    metadata.set_exclusive();
}

void prepare_exclusive_ownership(star::GradusHotOccCold2PLMetadataRemote& metadata) {
    metadata.set_ownership(star::GradusHotOccCold2PLMetadataRemote::Ownership::EXCLUSIVE);
}

template <class Metadata> void check_row_rw_lock() {
    Metadata metadata{true};
    std::unique_lock latch(metadata);

    CHECK(metadata.try_lock_row_read());
    CHECK(metadata.is_row_locked());
    CHECK(metadata.is_row_read_locked());
    CHECK(!metadata.is_row_write_locked());

    CHECK(metadata.try_lock_row_read());
    CHECK(!metadata.try_lock_row());

    metadata.unlock_row_read();
    CHECK(metadata.is_row_locked());
    CHECK(!metadata.try_lock_row());

    metadata.unlock_row_read();
    CHECK(!metadata.is_row_locked());
    prepare_exclusive_ownership(metadata);
    CHECK(metadata.try_lock_row());
    CHECK(metadata.is_row_locked());
    CHECK(!metadata.is_row_read_locked());
    CHECK(metadata.is_row_write_locked());
    CHECK(!metadata.try_lock_row_read());
    metadata.unlock_row();
    CHECK(!metadata.is_row_locked());
}

} // namespace

int main() {
    check_single_bit_latch<star::GradusHotOccCold2PLMetadataLocal>();
    check_single_bit_latch<star::GradusHotOccCold2PLMetadataRemote>();
    check_row_rw_lock<star::GradusHotOccCold2PLMetadataLocal>();
    check_row_rw_lock<star::GradusHotOccCold2PLMetadataRemote>();
    return 0;
}
