#pragma once

#include "common/Encoder.h"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <string>

#include <glog/logging.h>

namespace star {

using HostId = std::uint8_t;
using WorkerId = std::uint8_t;
using GroupId = std::uint8_t;

inline constexpr WorkerId kInvalidWorkerId = std::numeric_limits<WorkerId>::max();
inline constexpr GroupId kInvalidGroupId = std::numeric_limits<GroupId>::max();

class Message {
  public:
    static constexpr std::size_t kRoutingHeaderSize = sizeof(std::uint64_t);
    static constexpr std::size_t kOperationHeaderSize = sizeof(std::uint32_t);
    static constexpr std::size_t kHeaderSize = kRoutingHeaderSize + kOperationHeaderSize;

    Message() = default;

    static Message direct(HostId source_host,
                          WorkerId source_worker,
                          HostId destination_host,
                          WorkerId destination_worker,
                          std::uint8_t message_type,
                          std::uint8_t table_id,
                          std::uint16_t partition_id) {
        CHECK_NE(source_worker, kInvalidWorkerId);
        CHECK_NE(destination_worker, kInvalidWorkerId);
        return Message(source_host,
                       source_worker,
                       destination_host,
                       kInvalidGroupId,
                       destination_worker,
                       message_type,
                       table_id,
                       partition_id);
    }

    static Message anycast(HostId source_host,
                           WorkerId source_worker,
                           HostId destination_host,
                           GroupId destination_group,
                           std::uint8_t message_type,
                           std::uint8_t table_id,
                           std::uint16_t partition_id) {
        CHECK_NE(source_worker, kInvalidWorkerId);
        CHECK_NE(destination_group, kInvalidGroupId);
        return Message(source_host,
                       source_worker,
                       destination_host,
                       destination_group,
                       kInvalidWorkerId,
                       message_type,
                       table_id,
                       partition_id);
    }

    void append_bytes(const void* source, std::size_t size) {
        CHECK(validate());
        CHECK_LE(bytes_.size() + size, kMessageLengthMask);
        bytes_.append(static_cast<const char*>(source), size);
        set_message_length(bytes_.size());
    }

    bool assign_bytes(const void* source, std::size_t size) {
        bytes_.assign(static_cast<const char*>(source), size);
        return validate();
    }

    static std::size_t encoded_size(const void* source, std::size_t available_size) {
        if (available_size < kRoutingHeaderSize) {
            return 0;
        }
        std::uint64_t header = 0;
        std::memcpy(&header, source, sizeof(header));
        const auto size = static_cast<std::size_t>(header & kMessageLengthMask);
        if (size < kHeaderSize || size > available_size) {
            return 0;
        }
        return size;
    }

    Decoder decoder() const {
        CHECK(validate());
        return Decoder(StringPiece(bytes_.data() + kHeaderSize, bytes_.size() - kHeaderSize));
    }

    StringPiece payload() const {
        CHECK(validate());
        return StringPiece(bytes_.data() + kHeaderSize, bytes_.size() - kHeaderSize);
    }

    bool validate() const {
        if (bytes_.size() < kHeaderSize || bytes_.size() > kMessageLengthMask) {
            return false;
        }
        if (message_length() != bytes_.size()) {
            return false;
        }
        if (source_worker_id() == kInvalidWorkerId) {
            return false;
        }
        const bool has_group = destination_group_id() != kInvalidGroupId;
        const bool has_worker = destination_worker_id() != kInvalidWorkerId;
        return has_group != has_worker;
    }

    bool is_direct() const { return destination_worker_id() != kInvalidWorkerId; }
    bool is_anycast() const { return destination_group_id() != kInvalidGroupId; }

    HostId source_host_id() const { return routing_field<HostId>(kSourceHostOffset, kHostMask); }
    WorkerId source_worker_id() const { return routing_field<WorkerId>(kSourceWorkerOffset, kWorkerMask); }
    HostId destination_host_id() const { return routing_field<HostId>(kDestinationHostOffset, kHostMask); }
    GroupId destination_group_id() const {
        return routing_field<GroupId>(kDestinationGroupOffset, kGroupMask);
    }
    WorkerId destination_worker_id() const {
        return routing_field<WorkerId>(kDestinationWorkerOffset, kWorkerMask);
    }
    std::uint32_t message_length() const {
        return static_cast<std::uint32_t>(routing_header() & kMessageLengthMask);
    }

    std::uint8_t message_type() const {
        return static_cast<std::uint8_t>((operation_header() >> kMessageTypeOffset) & kOperationByteMask);
    }
    std::uint8_t table_id() const {
        return static_cast<std::uint8_t>((operation_header() >> kTableIdOffset) & kOperationByteMask);
    }
    std::uint16_t partition_id() const {
        return static_cast<std::uint16_t>(operation_header() & kPartitionIdMask);
    }

    const char* data() const { return bytes_.data(); }
    std::size_t size() const { return bytes_.size(); }

  private:
    static constexpr std::uint64_t kHostMask = (std::uint64_t{1} << 7) - 1;
    static constexpr std::uint64_t kWorkerMask = (std::uint64_t{1} << 8) - 1;
    static constexpr std::uint64_t kGroupMask = (std::uint64_t{1} << 8) - 1;
    static constexpr std::uint64_t kMessageLengthMask = (std::uint64_t{1} << 26) - 1;
    static constexpr std::uint32_t kOperationByteMask = 0xff;
    static constexpr std::uint32_t kPartitionIdMask = 0xffff;

    static constexpr std::size_t kSourceHostOffset = 57;
    static constexpr std::size_t kSourceWorkerOffset = 49;
    static constexpr std::size_t kDestinationHostOffset = 42;
    static constexpr std::size_t kDestinationGroupOffset = 34;
    static constexpr std::size_t kDestinationWorkerOffset = 26;
    static constexpr std::size_t kMessageTypeOffset = 24;
    static constexpr std::size_t kTableIdOffset = 16;

    Message(HostId source_host,
            WorkerId source_worker,
            HostId destination_host,
            GroupId destination_group,
            WorkerId destination_worker,
            std::uint8_t message_type,
            std::uint8_t table_id,
            std::uint16_t partition_id)
        : bytes_(kHeaderSize, '\0') {
        CHECK_LE(source_host, kHostMask);
        CHECK_LE(destination_host, kHostMask);

        std::uint64_t routing = (std::uint64_t{source_host} << kSourceHostOffset)
                                | (std::uint64_t{source_worker} << kSourceWorkerOffset)
                                | (std::uint64_t{destination_host} << kDestinationHostOffset)
                                | (std::uint64_t{destination_group} << kDestinationGroupOffset)
                                | (std::uint64_t{destination_worker} << kDestinationWorkerOffset)
                                | kHeaderSize;
        std::uint32_t operation = (std::uint32_t{message_type} << kMessageTypeOffset)
                                  | (std::uint32_t{table_id} << kTableIdOffset) | partition_id;
        std::memcpy(bytes_.data(), &routing, sizeof(routing));
        std::memcpy(bytes_.data() + kRoutingHeaderSize, &operation, sizeof(operation));
        CHECK(validate());
    }

    std::uint64_t routing_header() const {
        if (bytes_.size() < kRoutingHeaderSize) {
            return 0;
        }
        std::uint64_t header = 0;
        std::memcpy(&header, bytes_.data(), sizeof(header));
        return header;
    }

    std::uint32_t operation_header() const {
        if (bytes_.size() < kHeaderSize) {
            return 0;
        }
        std::uint32_t header = 0;
        std::memcpy(&header, bytes_.data() + kRoutingHeaderSize, sizeof(header));
        return header;
    }

    template <class T> T routing_field(std::size_t offset, std::uint64_t mask) const {
        return static_cast<T>((routing_header() >> offset) & mask);
    }

    void set_message_length(std::size_t size) {
        auto header = routing_header();
        header &= ~kMessageLengthMask;
        header |= size;
        std::memcpy(bytes_.data(), &header, sizeof(header));
    }

    std::string bytes_;
};

} // namespace star
