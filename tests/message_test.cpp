#include "common/Message.h"

#include <array>
#include <cstdint>
#include <cstring>
#include <string>

#include <glog/logging.h>

using namespace star;

namespace {

void test_direct_header_round_trip() {
    auto message = Message::direct(1, 2, 3, 4, 5, 6, 7);

    CHECK(message.validate());
    CHECK_EQ(message.source_host_id(), 1);
    CHECK_EQ(message.source_worker_id(), 2);
    CHECK_EQ(message.destination_host_id(), 3);
    CHECK_EQ(message.destination_worker_id(), 4);
    CHECK_EQ(message.destination_group_id(), kInvalidGroupId);
    CHECK_EQ(message.message_type(), 5);
    CHECK_EQ(message.table_id(), 6);
    CHECK_EQ(message.partition_id(), 7);
    CHECK_EQ(message.size(), Message::kHeaderSize);
}

void test_anycast_payload_round_trip() {
    auto message = Message::anycast(7, 8, 9, 10, 11, 12, 13);
    std::uint32_t number = 0x12345678;
    std::array<char, 5> text{'h', 'e', 'l', 'l', 'o'};

    message.append_bytes(&number, sizeof(number));
    message.append_bytes(text.data(), text.size());

    CHECK(message.validate());
    CHECK_EQ(message.destination_group_id(), 10);
    CHECK_EQ(message.destination_worker_id(), kInvalidWorkerId);
    CHECK_EQ(message.size(), Message::kHeaderSize + sizeof(number) + text.size());

    auto decoder = message.decoder();
    std::uint32_t decoded_number = 0;
    std::array<char, 5> decoded_text{};
    decoder.read_n_bytes(&decoded_number, sizeof(decoded_number));
    decoder.read_n_bytes(decoded_text.data(), decoded_text.size());

    CHECK_EQ(decoded_number, number);
    CHECK(decoded_text == text);
    CHECK_EQ(decoder.size(), 0);
}

void test_assign_rejects_truncated_message() {
    auto source = Message::direct(1, 2, 3, 4, 5, 6, 7);
    Message decoded;

    CHECK(!decoded.assign_bytes(source.data(), Message::kHeaderSize - 1));
    CHECK(!decoded.validate());
}

void test_assign_rejects_invalid_destination_xor() {
    auto source = Message::direct(1, 2, 3, 4, 5, 6, 7);
    std::string bytes(source.data(), source.size());
    std::uint64_t routing_header = 0;
    std::memcpy(&routing_header, bytes.data(), sizeof(routing_header));
    routing_header &= ~(std::uint64_t{0xff} << 26);
    routing_header |= std::uint64_t{kInvalidWorkerId} << 26;
    std::memcpy(bytes.data(), &routing_header, sizeof(routing_header));

    Message decoded;
    CHECK(!decoded.assign_bytes(bytes.data(), bytes.size()));
    CHECK(!decoded.validate());
}

void test_assign_copies_source_bytes() {
    auto source = Message::direct(1, 2, 3, 4, 5, 6, 7);
    std::string bytes(source.data(), source.size());
    Message decoded;

    CHECK(decoded.assign_bytes(bytes.data(), bytes.size()));
    bytes.assign(bytes.size(), '\0');

    CHECK(decoded.validate());
    CHECK_EQ(decoded.destination_worker_id(), 4);
}

} // namespace

int main() {
    test_direct_header_round_trip();
    test_anycast_payload_round_trip();
    test_assign_rejects_truncated_message();
    test_assign_rejects_invalid_destination_xor();
    test_assign_copies_source_bytes();
}
