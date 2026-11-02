#include "MessageBuffersFixture.h"
#include "protocol/TwoPLPasha/TwoPLPashaMessage.h"

#include <cstdint>
#include <tuple>

namespace {

class TestTable : public star::ITable {
  public:
    uint64_t get_plain_key(const void* key) override { return *static_cast<const uint64_t*>(key); }

    int compare_key(const void* a, const void* b) override {
        const auto lhs = *static_cast<const uint64_t*>(a);
        const auto rhs = *static_cast<const uint64_t*>(b);
        return lhs < rhs ? -1 : lhs > rhs ? 1 : 0;
    }

    std::tuple<void*, void*> search(const void* key) override {
        CHECK_EQ(*static_cast<const uint64_t*>(key), stored_key);
        return {&metadata, &value};
    }

    void* search_value(const void* key) override { return std::get<1>(search(key)); }
    void* search_metadata(const void* key) override { return std::get<0>(search(key)); }
    void scan(const void*, std::function<bool(const void*, void*, void*, bool)>) override { CHECK(false); }
    bool insert(const void*, const void*, bool = false) override { CHECK(false); }
    bool remove(const void*) override { CHECK(false); }
    void update(const void*, const void*, std::function<void(const void*, const void*)>) override { CHECK(false); }
    void deserialize_value(const void*, star::StringPiece) override { CHECK(false); }
    void serialize_value(star::Encoder&, const void*) override { CHECK(false); }

    std::size_t key_size() const override { return sizeof(stored_key); }
    std::size_t value_size() const override { return sizeof(value); }
    std::size_t field_size() const override { return sizeof(value); }
    std::size_t tableID() const override { return 0; }
    std::size_t partitionID() const override { return 0; }
    int tableType() const override { return HASHMAP; }

    uint64_t stored_key{7};
    uint64_t metadata{0};
    uint64_t value{42};
};

class OrderingMigrationManager : public star::MigrationManager {
  public:
    explicit OrderingMigrationManager(star::MessageBuffers& requester)
        : MigrationManager(
              [](star::ITable*, const void*, const std::tuple<void*, void*>&, bool, void*&) {
                  return star::migration_result::SUCCESS;
              },
              [](star::ITable*, const void*, const std::tuple<void*, void*>&) { return true; },
              [](star::ITable*, const void*, bool, bool&, void*&) { return true; },
              "OnDemand",
              "records",
              0,
              1),
          requester(requester) {}

    star::migration_result move_row_in(star::ITable*,
                                       const void*,
                                       const std::tuple<void*, void*>&,
                                       bool) override {
        return star::migration_result::SUCCESS;
    }

    bool move_row_out(uint64_t) override {
        move_out_called = true;
        requester.drain_public_buffer(1);
        star::Message response;
        response_was_visible_during_move_out = requester.try_receive(response);
        return true;
    }

    bool delete_specific_row_and_move_out(star::ITable*, const void*, bool) override { return false; }

    star::MessageBuffers& requester;
    bool move_out_called{false};
    bool response_was_visible_during_move_out{false};
};

void test_on_demand_move_out_finishes_before_migration_response_is_sent() {
    star::test::MessageBuffersTopology topology(2);
    auto requester = topology.make_endpoint(0);
    auto responder = topology.make_endpoint(1);
    OrderingMigrationManager manager(*requester);
    TestTable table;

    auto* previous_manager = star::migration_manager;
    star::migration_manager = &manager;

    auto request = star::Message::direct(
        0, 0, 1, 0, static_cast<std::uint8_t>(star::TwoPLPashaMessage::DATA_MIGRATION_REQUEST), 0, 0);
    std::string payload;
    star::Encoder encoder(payload);
    encoder << table.stored_key << uint64_t{11} << uint32_t{3};
    request.append_bytes(payload.data(), payload.size());

    star::TwoPLPashaMessageHandler::data_migration_request_handler(request, *responder, table, nullptr);

    CHECK(manager.move_out_called);
    CHECK(!manager.response_was_visible_during_move_out);
    requester->drain_public_buffer(1);
    star::Message response;
    CHECK(requester->try_receive(response));
    CHECK_EQ(response.message_type(),
             static_cast<std::uint8_t>(star::TwoPLPashaMessage::DATA_MIGRATION_RESPONSE));

    star::migration_manager = previous_manager;
}

} // namespace

int main() {
    test_on_demand_move_out_finishes_before_migration_response_is_sent();
    return 0;
}
