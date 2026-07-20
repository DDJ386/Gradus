#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLMessage.h"
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLMessage.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLMessage.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccMessage.h"
#include "tests/MessageBuffersFixture.h"

#include <cstdint>
#include <functional>
#include <tuple>
#include <vector>

namespace {

class TestTable : public star::ITable {
  public:
    uint64_t get_plain_key(const void* key) override { return *static_cast<const std::uint64_t*>(key); }

    int compare_key(const void* a, const void* b) override {
        const auto lhs = *static_cast<const std::uint64_t*>(a);
        const auto rhs = *static_cast<const std::uint64_t*>(b);
        return lhs < rhs ? -1 : lhs > rhs ? 1 : 0;
    }

    std::tuple<void*, void*> search(const void*) override { return {nullptr, nullptr}; }
    void* search_value(const void*) override { return nullptr; }
    void* search_metadata(const void*) override { return nullptr; }
    void scan(const void*, std::function<bool(const void*, void*, void*, bool)>) override { CHECK(false); }
    bool insert(const void*, const void*, bool = false) override { return false; }
    bool remove(const void*) override { return false; }
    void update(const void*, const void*, std::function<void(const void*, const void*)>) override { CHECK(false); }
    void deserialize_value(const void*, star::StringPiece) override { CHECK(false); }
    void serialize_value(star::Encoder&, const void*) override { CHECK(false); }

    std::size_t key_size() const override { return sizeof(std::uint64_t); }
    std::size_t value_size() const override { return sizeof(std::uint64_t); }
    std::size_t field_size() const override { return sizeof(std::uint64_t); }
    std::size_t tableID() const override { return 0; }
    std::size_t partitionID() const override { return 0; }
    int tableType() const override { return HASHMAP; }
};

template <class MessageType> void check_anycast_request(star::MessageBuffers& receiver, MessageType expected_type) {
    CHECK_EQ(receiver.drain_public_buffer(1), 1);
    star::Message message;
    CHECK(receiver.try_receive(message));
    CHECK_EQ(message.message_type(), static_cast<std::uint8_t>(expected_type));
    CHECK(message.is_anycast());
    CHECK_EQ(message.destination_host_id(), 1);
    CHECK_EQ(message.destination_group_id(), 0);
    CHECK_EQ(message.destination_worker_id(), star::kInvalidWorkerId);
}

void test_hot_occ_cold_2pl_request_factories_are_anycast() {
    star::test::MessageBuffersTopology topology(2, 2, 2);
    auto sender = topology.make_endpoint(0, 0);
    auto receiver = topology.make_endpoint(1, 1);
    TestTable table;
    std::uint64_t key = 7;
    std::uint64_t max_key = 9;
    star::GradusHotOccCold2PLMetadataLocal metadata{true};

    (void)star::GradusHotOccCold2PLMessageFactory::new_read_request_message(*sender, 1, 0, table, &key, 0);
    check_anycast_request(*receiver, star::GradusHotOccCold2PLMessage::READ_REQUEST);

    (void)star::GradusHotOccCold2PLMessageFactory::new_write_request_message(*sender, 1, 0, table, &key, 1);
    check_anycast_request(*receiver, star::GradusHotOccCold2PLMessage::WRITE_REQUEST);

    (void)star::GradusHotOccCold2PLMessageFactory::new_scan_request_message(*sender, 1, 0, table, &key, &max_key, 4, 2);
    check_anycast_request(*receiver, star::GradusHotOccCold2PLMessage::SCAN_REQUEST);

    (void)star::GradusHotOccCold2PLMessageFactory::new_insert_request_message(*sender, 1, 0, table, &key, 3);
    check_anycast_request(*receiver, star::GradusHotOccCold2PLMessage::INSERT_REQUEST);

    (void)star::GradusHotOccCold2PLMessageFactory::new_delete_request_message(*sender, 1, 0, table, &key, 4);
    check_anycast_request(*receiver, star::GradusHotOccCold2PLMessage::DELETE_REQUEST);

    (void)star::GradusHotOccCold2PLMessageFactory::new_remove_request_message(*sender, 1, 0, table, &key);
    check_anycast_request(*receiver, star::GradusHotOccCold2PLMessage::REMOVE_REQUEST);

    (void)star::GradusHotOccCold2PLMessageFactory::new_invalidate_request_message(
        *sender, 1, 0, table, &key, star::GradusHotOccCold2PLRequestType::READ, &metadata, 0, 0, 5);
    check_anycast_request(*receiver, star::GradusHotOccCold2PLMessage::INVALIDATE_REQUEST);
}

void test_hot_2pl_cold_2pl_request_factories_are_anycast() {
    star::test::MessageBuffersTopology topology(2, 2, 2);
    auto sender = topology.make_endpoint(0, 0);
    auto receiver = topology.make_endpoint(1, 1);
    TestTable table;
    std::uint64_t key = 7;
    std::uint64_t max_key = 9;
    star::GradusHot2PLCold2PLMetadataLocal metadata{true};

    (void)star::GradusHot2PLCold2PLMessageFactory::new_read_request_message(*sender, 1, 0, table, &key, 0);
    check_anycast_request(*receiver, star::GradusHot2PLCold2PLMessage::READ_REQUEST);

    (void)star::GradusHot2PLCold2PLMessageFactory::new_write_request_message(*sender, 1, 0, table, &key, 1);
    check_anycast_request(*receiver, star::GradusHot2PLCold2PLMessage::WRITE_REQUEST);

    (void)star::GradusHot2PLCold2PLMessageFactory::new_scan_request_message(*sender, 1, 0, table, &key, &max_key, 4, 2);
    check_anycast_request(*receiver, star::GradusHot2PLCold2PLMessage::SCAN_REQUEST);

    (void)star::GradusHot2PLCold2PLMessageFactory::new_insert_request_message(*sender, 1, 0, table, &key, 3);
    check_anycast_request(*receiver, star::GradusHot2PLCold2PLMessage::INSERT_REQUEST);

    (void)star::GradusHot2PLCold2PLMessageFactory::new_delete_request_message(*sender, 1, 0, table, &key, 4);
    check_anycast_request(*receiver, star::GradusHot2PLCold2PLMessage::DELETE_REQUEST);

    (void)star::GradusHot2PLCold2PLMessageFactory::new_remove_request_message(*sender, 1, 0, table, &key);
    check_anycast_request(*receiver, star::GradusHot2PLCold2PLMessage::REMOVE_REQUEST);

    (void)star::GradusHot2PLCold2PLMessageFactory::new_invalidate_request_message(
        *sender, 1, 0, table, &key, star::GradusHot2PLCold2PLRequestType::READ, &metadata, 0, 0, 5);
    check_anycast_request(*receiver, star::GradusHot2PLCold2PLMessage::INVALIDATE_REQUEST);
}

void test_hot_wait_die_2pl_cold_2pl_request_factories_are_anycast() {
    star::test::MessageBuffersTopology topology(2, 2, 2);
    auto sender = topology.make_endpoint(0, 0);
    auto receiver = topology.make_endpoint(1, 1);
    TestTable table;
    std::uint64_t key = 7;
    std::uint64_t max_key = 9;
    star::GradusHotWaitDie2PLCold2PLMetadataLocal metadata{true};

    (void)star::GradusHotWaitDie2PLCold2PLMessageFactory::new_read_request_message(*sender, 1, 0, table, &key, 0);
    check_anycast_request(*receiver, star::GradusHotWaitDie2PLCold2PLMessage::READ_REQUEST);

    (void)star::GradusHotWaitDie2PLCold2PLMessageFactory::new_write_request_message(*sender, 1, 0, table, &key, 1);
    check_anycast_request(*receiver, star::GradusHotWaitDie2PLCold2PLMessage::WRITE_REQUEST);

    (void)star::GradusHotWaitDie2PLCold2PLMessageFactory::new_scan_request_message(*sender, 1, 0, table, &key, &max_key,
                                                                                   4, 2);
    check_anycast_request(*receiver, star::GradusHotWaitDie2PLCold2PLMessage::SCAN_REQUEST);

    (void)star::GradusHotWaitDie2PLCold2PLMessageFactory::new_insert_request_message(*sender, 1, 0, table, &key, 3);
    check_anycast_request(*receiver, star::GradusHotWaitDie2PLCold2PLMessage::INSERT_REQUEST);

    (void)star::GradusHotWaitDie2PLCold2PLMessageFactory::new_delete_request_message(*sender, 1, 0, table, &key, 4);
    check_anycast_request(*receiver, star::GradusHotWaitDie2PLCold2PLMessage::DELETE_REQUEST);

    (void)star::GradusHotWaitDie2PLCold2PLMessageFactory::new_remove_request_message(*sender, 1, 0, table, &key);
    check_anycast_request(*receiver, star::GradusHotWaitDie2PLCold2PLMessage::REMOVE_REQUEST);

    (void)star::GradusHotWaitDie2PLCold2PLMessageFactory::new_invalidate_request_message(
        *sender, 1, 0, table, &key, star::GradusHotWaitDie2PLCold2PLRequestType::READ, &metadata, 0, 0, 5);
    check_anycast_request(*receiver, star::GradusHotWaitDie2PLCold2PLMessage::INVALIDATE_REQUEST);
}

void test_hot_occ_cold_occ_request_factories_are_anycast() {
    star::test::MessageBuffersTopology topology(2, 2, 2);
    auto sender = topology.make_endpoint(0, 0);
    auto receiver = topology.make_endpoint(1, 1);
    TestTable table;
    std::uint64_t key = 7;
    std::uint64_t max_key = 9;
    star::GradusHotOccColdOccMetadataLocal metadata{true};

    (void)star::GradusHotOccColdOccMessageFactory::new_read_request_message(*sender, 1, 0, table, &key, 0);
    check_anycast_request(*receiver, star::GradusHotOccColdOccMessage::READ_REQUEST);

    (void)star::GradusHotOccColdOccMessageFactory::new_write_request_message(*sender, 1, 0, table, &key, 1);
    check_anycast_request(*receiver, star::GradusHotOccColdOccMessage::WRITE_REQUEST);

    (void)star::GradusHotOccColdOccMessageFactory::new_scan_request_message(*sender, 1, 0, table, &key, &max_key, 4, 2);
    check_anycast_request(*receiver, star::GradusHotOccColdOccMessage::SCAN_REQUEST);

    (void)star::GradusHotOccColdOccMessageFactory::new_insert_request_message(*sender, 1, 0, table, &key, 3);
    check_anycast_request(*receiver, star::GradusHotOccColdOccMessage::INSERT_REQUEST);

    (void)star::GradusHotOccColdOccMessageFactory::new_delete_request_message(*sender, 1, 0, table, &key, 4);
    check_anycast_request(*receiver, star::GradusHotOccColdOccMessage::DELETE_REQUEST);

    (void)star::GradusHotOccColdOccMessageFactory::new_remove_request_message(*sender, 1, 0, table, &key);
    check_anycast_request(*receiver, star::GradusHotOccColdOccMessage::REMOVE_REQUEST);

    (void)star::GradusHotOccColdOccMessageFactory::new_invalidate_request_message(
        *sender, 1, 0, table, &key, star::GradusHotOccColdOccRequestType::READ, &metadata, 0, 0, 5);
    check_anycast_request(*receiver, star::GradusHotOccColdOccMessage::INVALIDATE_REQUEST);
}

void test_hot_occ_cold_occ_response_factory_is_direct() {
    star::test::MessageBuffersTopology topology(2, 2, 2);
    auto sender = topology.make_endpoint(0, 0);
    auto receiver = topology.make_endpoint(1, 1);
    TestTable table;

    (void)star::GradusHotOccColdOccMessageFactory::new_read_response_message(*sender, 1, 1, table, true, 3, 0, 0);
    CHECK_EQ(receiver->drain_public_buffer(1), 1);
    star::Message response;
    CHECK(receiver->try_receive(response));
    CHECK(response.is_direct());
    CHECK_EQ(response.destination_worker_id(), 1);
    CHECK_EQ(response.destination_group_id(), star::kInvalidGroupId);
}

} // namespace

int main() {
    test_hot_wait_die_2pl_cold_2pl_request_factories_are_anycast();
    test_hot_2pl_cold_2pl_request_factories_are_anycast();
    test_hot_occ_cold_2pl_request_factories_are_anycast();
    test_hot_occ_cold_occ_request_factories_are_anycast();
    test_hot_occ_cold_occ_response_factory_is_direct();
    return 0;
}
