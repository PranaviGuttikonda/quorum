#pragma once

// Given: Raft requires currentTerm, votedFor and the log to be on stable
//        storage before a node answers an RPC (Figure 2, "Persistent state on
//        all servers").
// Approach: load() returns everything for recovery. Writes are incremental:
//           term and vote together, and the log as "keep the first N entries,
//           then append these", which covers both append and conflict
//           truncation in one call.
//   - Durability: save_term_and_vote is durable when it returns. write_log
//     may be buffered, and is durable once sync() returns. The host calls
//     sync() before anything the node or its service produced leaves the
//     server (RaftCluster does it on every send), so all the log writes of
//     one step share one fsync.
//   - Snapshots (§7): save_snapshot is durable when it returns. It drops
//     every entry the snapshot covers. If the log holds the snapshot's last
//     entry with the same term, the entries after it are kept; otherwise the
//     whole log is dropped (Figure 13, steps 6 and 7). Log indices stay
//     absolute: write_log's `keep` counts from index 1 and must not be below
//     the snapshot.
//   - MemoryStorage outlives the RaftNode (the cluster's provider owns it),
//     so a simulated crash keeps all of it. FileStorage (file_storage.h) is
//     the disk-backed version.

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <vector>

#include "quorum/raft/log.h"
#include "quorum/raft/types.h"

namespace quorum::raft {

struct PersistentState {
    Term current_term = 0;
    std::optional<NodeId> voted_for;
    std::vector<LogEntry> log;  // log[i] has index snapshot.index + i + 1
    Snapshot snapshot = {};
    LogIndex last_index() const { return snapshot.index + log.size(); }
    bool operator==(const PersistentState&) const = default;
};

// The entries of `log` (which starts after `base`) that survive a snapshot at
// `s`: those after s.index if the log holds s.index with s.term, else none.
std::vector<LogEntry> entries_after_snapshot(LogIndex base, const std::vector<LogEntry>& log,
                                             const Snapshot& s);

class Storage {
public:
    virtual ~Storage() = default;
    virtual PersistentState load() const = 0;
    // Durable when it returns.
    virtual void save_term_and_vote(Term term, std::optional<NodeId> voted_for) = 0;
    // Keeps entries 1..keep and appends `entries` after them. Throws if keep
    // is beyond the end of the log or below the snapshot. Durable after the
    // next sync().
    virtual void write_log(LogIndex keep, std::span<const LogEntry> entries) = 0;
    // Durable when it returns. See the header comment for what it keeps.
    virtual void save_snapshot(const Snapshot& snapshot) = 0;
    // Makes every earlier write durable. Cheap when there is nothing to sync.
    virtual void sync() = 0;
};

class MemoryStorage final : public Storage {
public:
    PersistentState load() const override { return state_; }

    void save_term_and_vote(Term term, std::optional<NodeId> voted_for) override {
        state_.current_term = term;
        state_.voted_for = voted_for;
        ++hard_state_writes_;
    }

    void write_log(LogIndex keep, std::span<const LogEntry> entries) override {
        if (keep > state_.last_index()) throw std::out_of_range("MemoryStorage::write_log: keep > size");
        if (keep < state_.snapshot.index)
            throw std::out_of_range("MemoryStorage::write_log: keep is inside the snapshot");
        if (keep < state_.last_index()) {
            truncated_entries_ += state_.last_index() - keep;
            state_.log.resize(keep - state_.snapshot.index);
        }
        state_.log.insert(state_.log.end(), entries.begin(), entries.end());
        ++log_writes_;
    }

    void save_snapshot(const Snapshot& snapshot) override {
        state_.log = entries_after_snapshot(state_.snapshot.index, state_.log, snapshot);
        state_.snapshot = snapshot;
        ++snapshot_writes_;
    }

    void sync() override {}

    std::uint64_t hard_state_writes() const { return hard_state_writes_; }
    std::uint64_t log_writes() const { return log_writes_; }
    std::uint64_t snapshot_writes() const { return snapshot_writes_; }
    // Total entries ever removed by conflict truncation.
    std::uint64_t truncated_entries() const { return truncated_entries_; }

private:
    PersistentState state_;
    std::uint64_t hard_state_writes_ = 0;
    std::uint64_t log_writes_ = 0;
    std::uint64_t snapshot_writes_ = 0;
    std::uint64_t truncated_entries_ = 0;
};

inline std::vector<LogEntry> entries_after_snapshot(LogIndex base, const std::vector<LogEntry>& log,
                                                    const Snapshot& s) {
    if (s.index < base) throw std::logic_error("entries_after_snapshot: snapshot is older than the log");
    if (s.index == base) return log;
    if (s.index > base + log.size() || log[s.index - base - 1].term != s.term) return {};
    return std::vector<LogEntry>(log.begin() + static_cast<std::ptrdiff_t>(s.index - base), log.end());
}

}  // namespace quorum::raft
