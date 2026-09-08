#include "protocol/Gradus/GradusPromotionRuntime.h"
#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLMetadata.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLMetadata.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccMetadata.h"
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLMetadata.h"

#include <glog/logging.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <thread>

namespace {

using Metadata = star::GradusHotOccColdOccMetadataLocal;
using MetadataPair = star::GradusPromotionMetadataPair<Metadata>;
using Manager = star::GradusPromotionManager<typename MetadataPair::Local, typename MetadataPair::Remote>;
using SlotState = star::GradusPromotionSlotState;
static_assert(sizeof(star::GradusPromotionSlot) <= 128);

star::GradusPromotionConfig config(std::size_t budget, std::size_t slots, std::size_t scan_limit = 16) {
    star::GradusPromotionConfig result;
    result.host_id = 0;
    result.local_memory_bytes = budget;
    result.max_slots = slots;
    result.clock_scan_limit = scan_limit;
    return result;
}

star::GradusPromotionValueSizes value_sizes(std::size_t table_0 = 0, std::size_t table_1 = 0) {
    star::GradusPromotionValueSizes result{};
    result[0] = table_0;
    result[1] = table_1;
    return result;
}

template <typename MetadataType> void give_sole_shared_ownership(MetadataType& metadata) {
    std::unique_lock latch(metadata);
    metadata.set_ownership(0);
}

star::GradusHotKey key(uint64_t value, std::size_t table_id = 0) {
    return star::GradusHotKey(&value, sizeof(value), table_id);
}

template <typename MetadataType> void clear_reference(MetadataType& metadata) {
    std::unique_lock latch(metadata);
    metadata.clear_referenced();
}

template <typename MetadataType> void test_metadata_variant_support() {
    using Pair = star::GradusPromotionMetadataPair<MetadataType>;
    star::GradusPromotionManager<typename Pair::Local, typename Pair::Remote> manager(config(16, 2), value_sizes(8));
    MetadataType metadata{true};
    give_sole_shared_ownership(metadata);
    std::array<std::byte, 8> cxl{};
    const auto candidate_key = key(0x1234);
    CHECK(manager.try_promote(metadata, cxl.data(), candidate_key));
    {
        std::unique_lock latch(metadata);
        const auto slot_id = metadata.get_promotion_slot();
        metadata.reset_ownership(0);
        CHECK_EQ(metadata.get_promotion_slot(), slot_id);
        CHECK(metadata.get_local_ptr() != nullptr);
        metadata.set_ownership(0);
        CHECK(manager.demote_for_publication(metadata));
        manager.detach_for_delete(metadata);
    }
}

template <typename RemoteMetadata> void test_remote_metadata_promotion_support() {
    using Pair = star::GradusPromotionMetadataPair<RemoteMetadata>;
    star::GradusPromotionManager<typename Pair::Local, typename Pair::Remote> manager(config(16, 2), value_sizes(8));
    RemoteMetadata metadata{true};
    {
        std::unique_lock latch(metadata);
        metadata.set_ownership(RemoteMetadata::Ownership::SHARED);
        CHECK(metadata.is_valid());
        CHECK(!metadata.is_row_locked());
        CHECK(metadata.get_ownership() == RemoteMetadata::Ownership::SHARED);
        CHECK(!metadata.is_promotion_registered()) << metadata.get_promotion_slot();
    }
    std::array<std::byte, 8> cxl{};
    const auto candidate_key = key(0x5678);
    CHECK(manager.try_promote(metadata, cxl.data(), candidate_key));
    {
        std::unique_lock latch(metadata);
        auto* local = static_cast<std::byte*>(metadata.get_local_ptr());
        CHECK(local != nullptr);
        local[0] = std::byte{0x5a};
        metadata.set_dirty();
        CHECK(manager.demote_for_publication(metadata));
        CHECK(cxl[0] == std::byte{0x5a});
        manager.detach_for_delete(metadata);
    }
    CHECK_EQ(manager.resident_bytes(), 0);
    CHECK_EQ(manager.occupied_slots(), 0);
}

void test_promotion_eligibility_and_minimal_stats() {
    Manager manager(config(64, 4), value_sizes(8));
    std::array<std::byte, 8> cxl{};
    const auto candidate_key = key(20);

    Metadata metadata{true};
    give_sole_shared_ownership(metadata);
    CHECK(manager.try_promote(metadata, cxl.data(), candidate_key));

    const auto snapshot = manager.stats_snapshot();
    CHECK_EQ(snapshot.promotion_count, 1);
    CHECK_EQ(snapshot.promoted_bytes, cxl.size());
    CHECK_EQ(snapshot.demotion_count, 0);
    CHECK_EQ(snapshot.demoted_bytes, 0);
    manager.shutdown();
}

void test_publication_demotion_and_quarantine() {
    Manager manager(config(64, 4), value_sizes(8, 8));
    Metadata dirty_metadata{true};
    Metadata clean_metadata{true};
    give_sole_shared_ownership(dirty_metadata);
    give_sole_shared_ownership(clean_metadata);
    std::array<std::byte, 8> dirty_cxl{};
    std::array<std::byte, 8> clean_cxl{};
    dirty_cxl[0] = std::byte{1};
    clean_cxl[0] = std::byte{2};
    const auto dirty_key = key(30, 0);
    const auto clean_key = key(31, 1);
    CHECK(manager.try_promote(dirty_metadata, dirty_cxl.data(), dirty_key));
    CHECK(manager.try_promote(clean_metadata, clean_cxl.data(), clean_key));

    auto* dirty_local = static_cast<std::byte*>(dirty_metadata.get_local_ptr());
    dirty_local[0] = std::byte{9};
    dirty_metadata.set_dirty();
    clean_cxl[0] = std::byte{7};
    {
        std::unique_lock latch(dirty_metadata);
        CHECK(manager.demote_for_publication(dirty_metadata));
    }
    {
        std::unique_lock latch(clean_metadata);
        CHECK(manager.demote_for_publication(clean_metadata));
    }

    CHECK(dirty_cxl[0] == std::byte{9});
    CHECK(clean_cxl[0] == std::byte{7});
    CHECK(dirty_metadata.is_promotion_registered());
    CHECK(clean_metadata.is_promotion_registered());
    CHECK_EQ(manager.resident_bytes(), 0);
    {
        std::unique_lock latch(dirty_metadata);
        manager.detach_for_delete(dirty_metadata);
    }
    {
        std::unique_lock latch(clean_metadata);
        manager.detach_for_delete(clean_metadata);
    }
    CHECK(!dirty_metadata.is_promotion_registered());
    CHECK(!clean_metadata.is_promotion_registered());

    const auto snapshot = manager.stats_snapshot();
    CHECK_EQ(snapshot.promotion_count, 2);
    CHECK_EQ(snapshot.promoted_bytes, 16);
    CHECK_EQ(snapshot.demotion_count, 2);
    CHECK_EQ(snapshot.demoted_bytes, 16);
}

void test_bounded_clock_multi_victim_admission() {
    Manager manager(config(8, 3, 3), value_sizes(4, 8));
    Metadata first{true};
    Metadata second{true};
    Metadata large{true};
    give_sole_shared_ownership(first);
    give_sole_shared_ownership(second);
    give_sole_shared_ownership(large);

    std::array<std::byte, 4> first_cxl{};
    std::array<std::byte, 4> second_cxl{};
    std::array<std::byte, 8> large_cxl{};
    const auto first_key = key(40, 0);
    const auto second_key = key(41, 0);
    const auto large_key = key(42, 1);
    CHECK(manager.try_promote(first, first_cxl.data(), first_key));
    CHECK(manager.try_promote(second, second_cxl.data(), second_key));
    CHECK_EQ(manager.resident_bytes(), 8);

    CHECK(!manager.try_promote(large, large_cxl.data(), large_key));
    CHECK(manager.try_promote(large, large_cxl.data(), large_key));
    CHECK(first.get_local_ptr() == nullptr);
    CHECK(second.get_local_ptr() == nullptr);
    CHECK(large.get_local_ptr() != nullptr);
    CHECK_EQ(manager.resident_bytes(), 8);
    CHECK_EQ(manager.occupied_slots(), 1);

    const auto snapshot = manager.stats_snapshot();
    CHECK_EQ(snapshot.promotion_count, 3);
    CHECK_EQ(snapshot.promoted_bytes, 16);
    CHECK_EQ(snapshot.demotion_count, 2);
    CHECK_EQ(snapshot.demoted_bytes, 8);
    manager.shutdown();
}

void test_scan_failure_rolls_back_claimed_victims() {
    Manager manager(config(8, 2, 1), value_sizes(4, 8));
    Metadata first{true};
    Metadata second{true};
    Metadata candidate{true};
    give_sole_shared_ownership(first);
    give_sole_shared_ownership(second);
    give_sole_shared_ownership(candidate);
    std::array<std::byte, 4> first_cxl{};
    std::array<std::byte, 4> second_cxl{};
    std::array<std::byte, 8> candidate_cxl{};
    const auto first_key = key(50, 0);
    const auto second_key = key(51, 0);
    const auto candidate_key = key(52, 1);
    CHECK(manager.try_promote(first, first_cxl.data(), first_key));
    CHECK(manager.try_promote(second, second_cxl.data(), second_key));
    clear_reference(first);
    clear_reference(second);

    CHECK(!manager.try_promote(candidate, candidate_cxl.data(), candidate_key));
    CHECK(first.get_local_ptr() != nullptr);
    CHECK(second.get_local_ptr() != nullptr);
    CHECK(candidate.get_local_ptr() == nullptr);
    CHECK_EQ(manager.resident_bytes(), 8);
    CHECK_EQ(manager.stats_snapshot().demotion_count, 0);
    for (std::size_t slot_id = 0; slot_id < 2; ++slot_id) {
        CHECK(manager.slot_state(slot_id) == SlotState::OCCUPIED);
    }
    manager.shutdown();
}

void test_hot_budget_evicts_clock_resident() {
    Manager manager(config(8, 2, 2), value_sizes(8));
    Metadata metadata{true};
    give_sole_shared_ownership(metadata);
    std::array<std::byte, 8> cxl{};
    CHECK(manager.try_promote(metadata, cxl.data(), key(55)));
    clear_reference(metadata);

    CHECK(manager.try_reserve_hot_bytes(8));
    CHECK(metadata.get_local_ptr() == nullptr);
    CHECK(!metadata.is_promotion_registered());
    CHECK_EQ(manager.occupied_slots(), 0);
    CHECK_EQ(manager.resident_bytes(), 8);
    manager.release_hot_bytes(8);
    CHECK_EQ(manager.resident_bytes(), 0);
}

void test_concurrent_admissions_claim_disjoint_victims() {
    Manager manager(config(16, 4, 4), value_sizes(4, 8));
    std::array<Metadata, 4> residents{Metadata{true}, Metadata{true}, Metadata{true}, Metadata{true}};
    std::array<std::array<std::byte, 4>, 4> resident_cxl{};
    std::array<star::GradusHotKey, 4> resident_keys{key(60, 0), key(61, 0), key(62, 0), key(63, 0)};
    for (std::size_t i = 0; i < residents.size(); ++i) {
        give_sole_shared_ownership(residents[i]);
        CHECK(manager.try_promote(residents[i], resident_cxl[i].data(), resident_keys[i]));
        clear_reference(residents[i]);
    }

    Metadata first_candidate{true};
    Metadata second_candidate{true};
    give_sole_shared_ownership(first_candidate);
    give_sole_shared_ownership(second_candidate);
    std::array<std::byte, 8> first_cxl{};
    std::array<std::byte, 8> second_cxl{};
    const auto first_key = key(70, 1);
    const auto second_key = key(71, 1);
    std::atomic_uint32_t ready{0};
    std::atomic_bool start{false};
    bool first_result = false;
    bool second_result = false;
    auto promote = [&](Metadata& metadata, std::array<std::byte, 8>& cxl, const star::GradusHotKey& candidate_key,
                       bool& result) {
        ready.fetch_add(1, std::memory_order_release);
        while (!start.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        result = manager.try_promote(metadata, cxl.data(), candidate_key);
    };
    std::thread first_thread(promote, std::ref(first_candidate), std::ref(first_cxl), std::cref(first_key),
                             std::ref(first_result));
    std::thread second_thread(promote, std::ref(second_candidate), std::ref(second_cxl), std::cref(second_key),
                              std::ref(second_result));
    while (ready.load(std::memory_order_acquire) != 2) {
        std::this_thread::yield();
    }
    start.store(true, std::memory_order_release);
    first_thread.join();
    second_thread.join();

    CHECK(first_result);
    CHECK(second_result);
    CHECK_EQ(manager.resident_bytes(), 16);
    CHECK_EQ(manager.occupied_slots(), 2);
    for (auto& resident : residents) {
        CHECK(resident.get_local_ptr() == nullptr);
    }
    CHECK(first_candidate.get_local_ptr() != nullptr);
    CHECK(second_candidate.get_local_ptr() != nullptr);
    const auto snapshot = manager.stats_snapshot();
    CHECK_EQ(snapshot.promotion_count, 6);
    CHECK_EQ(snapshot.demotion_count, 4);
    manager.shutdown();
}

void test_delete_detaches_slot_synchronously() {
    Manager manager(config(64, 2), value_sizes(8));
    Metadata metadata{true};
    give_sole_shared_ownership(metadata);
    std::array<std::byte, 8> cxl{};
    const auto candidate_key = key(80);
    CHECK(manager.try_promote(metadata, cxl.data(), candidate_key));
    const auto slot_id = metadata.get_promotion_slot();

    {
        std::unique_lock latch(metadata);
        metadata.set_valid(false);
        manager.detach_for_delete(metadata);
    }
    CHECK(metadata.get_local_ptr() == nullptr);
    CHECK(!metadata.is_promotion_registered());
    CHECK(manager.slot_state(slot_id) == SlotState::FREE);
    CHECK_EQ(manager.resident_bytes(), 0);
    CHECK_EQ(manager.stats_snapshot().demotion_count, 1);
}

void test_runtime_access_publication_and_delete_helpers() {
    Manager manager(config(64, 2), value_sizes(8));
    struct Context {
        void* gradus_promotion_runtime;
        double gradus_promotion_sample_probability;
    } context{&manager, 1.0};
    struct Random {
        double next_double() { return 0.0; }
    } random;

    Metadata metadata{true};
    give_sole_shared_ownership(metadata);
    std::array<std::byte, 8> cxl{};
    const uint64_t raw_key = 90;

    { std::unique_lock latch(metadata); star::gradus_try_promote_access(context, random, metadata, cxl.data(), &raw_key, sizeof(raw_key), 0); }
    CHECK(metadata.get_local_ptr() == nullptr);
    { std::unique_lock latch(metadata); star::gradus_try_promote_access(context, random, metadata, cxl.data(), &raw_key, sizeof(raw_key), 0); }
    CHECK(metadata.get_local_ptr() != nullptr);
    {
        std::unique_lock latch(metadata);
        auto* selected = static_cast<std::byte*>(star::gradus_select_value_locked(metadata, cxl.data()));
        CHECK(selected == metadata.get_local_ptr());
        selected[0] = std::byte{7};
        metadata.set_dirty();
        star::gradus_demote_for_publication(context, metadata);
    }
    CHECK(cxl[0] == std::byte{7});
    CHECK(metadata.get_local_ptr() == nullptr);
    CHECK(metadata.is_promotion_registered());
    CHECK(!metadata.set_referenced());
    metadata.clear_referenced();

    { std::unique_lock latch(metadata); star::gradus_try_promote_access(context, random, metadata, cxl.data(), &raw_key, sizeof(raw_key), 0); }
    CHECK(metadata.get_local_ptr() == nullptr);
    {
        std::unique_lock latch(metadata);
        metadata.set_valid(false);
        star::gradus_detach_for_delete(context, metadata);
    }
    CHECK(!metadata.is_promotion_registered());

    Metadata remote_candidate{true};
    give_sole_shared_ownership(remote_candidate);
    { std::unique_lock latch(remote_candidate); star::gradus_try_promote_access(context, random, remote_candidate, cxl.data(), &raw_key, sizeof(raw_key), 0); }
    CHECK(remote_candidate.get_local_ptr() == nullptr);
    {
        std::unique_lock latch(remote_candidate);
        star::gradus_demote_for_publication(context, remote_candidate);
    }
    CHECK(!remote_candidate.set_referenced());
}

} // namespace

int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    test_metadata_variant_support<star::GradusHotOccColdOccMetadataLocal>();
    test_metadata_variant_support<star::GradusHotOccCold2PLMetadataLocal>();
    test_metadata_variant_support<star::GradusHot2PLCold2PLMetadataLocal>();
    test_metadata_variant_support<star::GradusHotWaitDie2PLCold2PLMetadataLocal>();
    test_remote_metadata_promotion_support<star::GradusHotOccColdOccMetadataRemote>();
    test_remote_metadata_promotion_support<star::GradusHotOccCold2PLMetadataRemote>();
    test_remote_metadata_promotion_support<star::GradusHot2PLCold2PLMetadataRemote>();
    test_remote_metadata_promotion_support<star::GradusHotWaitDie2PLCold2PLMetadataRemote>();
    test_promotion_eligibility_and_minimal_stats();
    test_publication_demotion_and_quarantine();
    test_bounded_clock_multi_victim_admission();
    test_scan_failure_rolls_back_claimed_victims();
    test_hot_budget_evicts_clock_resident();
    test_concurrent_admissions_claim_disjoint_victims();
    test_delete_detaches_slot_synchronously();
    test_runtime_access_publication_and_delete_helpers();
    return 0;
}
