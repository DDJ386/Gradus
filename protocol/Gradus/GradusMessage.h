#pragma once

#include "common/Message.h"
#include "common/MessagePiece.h"
#include "core/Table.h"
#include "protocol/Gradus/GradusTransaction.h"

#include <glog/logging.h>

namespace star {

enum class GradusMessage {
    // TODO
};

class GradusMessageFactory {
    // TODO
};

class GradusMessageHandler {
    using Transaction = GradusTransaction;

  public:
    static std::vector<std::function<void(MessagePiece, Message&, ITable&, Transaction*)>>
    get_message_handlers() {
        LOG(INFO) << "Getting message handlers for GradusMessageHandler";
        return {};
    }
};
} // namespace star