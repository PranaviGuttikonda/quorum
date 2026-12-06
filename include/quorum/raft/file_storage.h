#pragma once

// Given: Raft's persistent state (Figure 2) must survive power loss, and a
//        crash may leave the last write torn.
// Approach: three files in one directory.
//   - "log": append-only records, one LogEntry each. A record is
//         u32 length | u32 crc32(length) | u32 crc32(payload) | payload
//     (little-endian). The length has its own checksum, so a flipped bit in a
//     length reads as corruption instead of a record running past the end.
//     Conflict truncation cuts the file at a record boundary. Appends are
//     buffered until sync(), so one step's entries share one fsync. A log
//     rewritten after a snapshot starts with a base record holding the
//     snapshot's index; its first entry is the one after that. A log
//     without one starts at index 1.
//   - "meta": one record holding currentTerm and votedFor, replaced
//     atomically: write "meta.tmp", fsync it, rename it over "meta", fsync
//     the directory. A crash leaves either the old or the new file.
//   - "snap": one record holding the snapshot (index, term, data), replaced
//     the same way through "snap.tmp". After it is in place, the log is
//     rewritten without the entries it covers: "log.tmp" gets the base
//     record and the surviving entries, is fsynced, and is renamed over
//     "log". A crash between the two steps leaves the new snapshot and the
//     old log; recovery notices the log's base is behind the snapshot and
//     finishes the rewrite.
//   - Recovery (the constructor) reads records until the first bad one. A
//     bad record is the torn tail of the last write if nothing follows it:
//     its header or payload runs past the end of the file, or it is the
//     final record and its payload checksum fails. That tail is truncated
//     and synced. Anything else (a bad length check anywhere, a bad record
//     with bytes after it, an undecodable payload, a damaged meta file) is
//     corruption of data that was synced, and throws StorageCorruption.
//     Skipping it could silently drop committed entries.
//   - After any exception from a write, the object must be discarded and
//     the files recovered by a new FileStorage.

#include <cstdint>
#include <stdexcept>
#include <string>
#include <vector>

#include "quorum/raft/storage.h"
#include "quorum/storage/filesystem.h"

namespace quorum::raft {

struct StorageCorruption : std::runtime_error {
    using std::runtime_error::runtime_error;
};

struct RecoveryReport {
    bool created = false;          // there was no log yet
    std::uint64_t records = 0;     // entries recovered
    std::uint64_t torn_bytes = 0;  // tail bytes truncated
};

class FileStorage final : public Storage {
public:
    static constexpr const char* kLog = "log";
    static constexpr const char* kMeta = "meta";
    static constexpr const char* kMetaTmp = "meta.tmp";
    static constexpr const char* kSnap = "snap";
    static constexpr const char* kSnapTmp = "snap.tmp";
    static constexpr const char* kLogTmp = "log.tmp";

    // Recovers from `fs`, creating an empty log if there is none. Throws
    // StorageCorruption as described above.
    explicit FileStorage(storage::FileSystem& fs);

    PersistentState load() const override { return state_; }
    void save_term_and_vote(Term term, std::optional<NodeId> voted_for) override;
    void write_log(LogIndex keep, std::span<const LogEntry> entries) override;
    void save_snapshot(const Snapshot& snapshot) override;
    void sync() override;

    const RecoveryReport& recovery() const { return recovery_; }
    bool has_unsynced_writes() const { return dirty_; }

private:
    void replace(const char* tmp, const char* name, std::string_view contents);
    void rewrite_log();

    storage::FileSystem& fs_;
    PersistentState state_;
    // offsets_[i]: where entry snapshot.index + i + 1 starts in the log file.
    std::vector<std::uint64_t> offsets_;
    std::uint64_t end_ = 0;               // log file size
    bool dirty_ = false;
    RecoveryReport recovery_;
};

// Record framing, exposed for tests.
std::string encode_record(std::string_view payload);

}  // namespace quorum::raft
