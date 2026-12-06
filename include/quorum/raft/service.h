#pragma once

// Given: an application (such as the KV store) needs to run beside each Raft
//        node: consume committed entries, talk to clients, and propose
//        commands.
// Approach: a per-incarnation Service object, created when its node boots and
//           destroyed when the node crashes, so it holds only volatile state.
//           Anything durable must be rebuilt from the log through on_apply,
//           or, with snapshots on, from a snapshot through restore.

#include <functional>
#include <stdexcept>
#include <memory>
#include <string>
#include <string_view>

#include "quorum/raft/log.h"
#include "quorum/raft/types.h"

namespace quorum::raft {

class RaftNode;

class Service {
public:
    virtual ~Service() = default;
    // Called for every committed entry, in index order, no-ops included.
    virtual void on_apply(LogIndex index, const LogEntry& entry) = 0;
    // A message from a non-server node (a client).
    virtual void on_client_message(NodeId from, std::string_view payload) = 0;
    // Encodes the state after the last applied entry. Only called with
    // snapshots on, so services that never use them needn't override it.
    virtual std::string snapshot() const {
        throw std::logic_error("Service: snapshots are on but this service can't take one");
    }
    // Replaces all state with `s`. The next on_apply is for s.index + 1.
    virtual void restore(const Snapshot& s) {
        (void)s;
        throw std::logic_error("Service: snapshots are on but this service can't restore one");
    }
};

using ServiceSend = std::function<void(NodeId to, std::string payload)>;
using ServiceFactory =
    std::function<std::unique_ptr<Service>(NodeId self, RaftNode& node, ServiceSend send)>;

}  // namespace quorum::raft
