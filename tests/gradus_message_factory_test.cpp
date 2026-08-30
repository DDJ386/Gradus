#include "protocol/Gradus/GradusMessageFactory.h"
#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLMessage.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLMessage.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccMessage.h"
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLMessage.h"

#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace {

using star::GradusMessage;
using star::GradusMessageFactory;
using star::GradusRequestType;

static_assert(static_cast<std::uint8_t>(GradusMessage::READ_REQUEST)
              == static_cast<std::uint8_t>(star::ControlMessage::NFIELDS));
static_assert(static_cast<std::uint8_t>(GradusMessage::INVALIDATE_REQUEST)
              == static_cast<std::uint8_t>(star::ControlMessage::NFIELDS) + 12);
static_assert(static_cast<std::uint8_t>(GradusMessage::INVALIDATE_RESPONSE)
              == static_cast<std::uint8_t>(star::ControlMessage::NFIELDS) + 13);
static_assert(static_cast<std::uint8_t>(GradusMessage::MESSAGE_NUMBER)
              == static_cast<std::uint8_t>(star::ControlMessage::NFIELDS) + 15);
static_assert(static_cast<std::uint8_t>(GradusRequestType::READ_WRITE) == 4);

static_assert(std::is_same_v<star::GradusHot2PLCold2PLMessage, GradusMessage>);
static_assert(std::is_same_v<star::GradusHot2PLCold2PLRequestType, GradusRequestType>);
static_assert(std::is_same_v<star::GradusHot2PLCold2PLMessageFactory, GradusMessageFactory>);
static_assert(std::is_same_v<star::GradusHotOccCold2PLMessage, GradusMessage>);
static_assert(std::is_same_v<star::GradusHotOccCold2PLRequestType, GradusRequestType>);
static_assert(std::is_same_v<star::GradusHotOccCold2PLMessageFactory, GradusMessageFactory>);
static_assert(std::is_same_v<star::GradusHotOccColdOccMessage, GradusMessage>);
static_assert(std::is_same_v<star::GradusHotOccColdOccRequestType, GradusRequestType>);
static_assert(std::is_same_v<star::GradusHotOccColdOccMessageFactory, GradusMessageFactory>);
static_assert(std::is_same_v<star::GradusHotWaitDie2PLCold2PLMessage, GradusMessage>);
static_assert(std::is_same_v<star::GradusHotWaitDie2PLCold2PLRequestType, GradusRequestType>);
static_assert(std::is_same_v<star::GradusHotWaitDie2PLCold2PLMessageFactory, GradusMessageFactory>);

using InvalidateRequest = std::size_t (*)(star::MessageBuffers&, star::HostId, star::GroupId, star::ITable&,
                                          const void*, GradusRequestType, void*, star::HostId, star::WorkerId,
                                          std::uint32_t);
using InvalidateResponse = std::size_t (*)(star::MessageBuffers&, star::HostId, star::WorkerId, star::ITable&, bool,
                                           std::uint64_t, std::uint64_t, GradusRequestType, void*, star::HostId,
                                           star::WorkerId, std::uint32_t);

static_assert(std::is_same_v<decltype(&GradusMessageFactory::new_invalidate_request_message), InvalidateRequest>);
static_assert(std::is_same_v<decltype(&GradusMessageFactory::new_invalidate_response_message), InvalidateResponse>);

} // namespace

int main() {}
