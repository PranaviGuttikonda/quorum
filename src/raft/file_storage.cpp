#include "quorum/raft/file_storage.h"

#include "quorum/codec/text.h"
#include "quorum/storage/crc32.h"

namespace quorum::raft {

namespace {

constexpr std::size_t kHeader = 12;

void put_u32(std::string& out, std::uint32_t v) {
    for (int i = 0; i < 4; ++i) out += static_cast<char>((v >> (8 * i)) & 0xFF);
}

std::uint32_t get_u32(std::string_view s, std::size_t at) {
    std::uint32_t v = 0;
    for (int i = 0; i < 4; ++i)
        v |= static_cast<std::uint32_t>(static_cast<unsigned char>(s[at + i])) << (8 * i);
    return v;
}

std::string encode_entry(const LogEntry& e) {
    return codec::Writer("E").u64(e.term).u64(static_cast<std::uint64_t>(e.kind)).bytes(e.command).str();
}

std::optional<LogEntry> decode_entry(std::string_view s) {
    codec::Reader r(s);
    const auto tag = r.token();
    const auto term = r.u64();
    const auto kind = r.u64();
    const auto cmd = r.bytes();
    if (!tag || *tag != "E" || !term || !kind || *kind > 1 || !cmd || !r.done()) return std::nullopt;
    return LogEntry(*term, std::string(*cmd), static_cast<EntryKind>(*kind));
}

std::string encode_meta(Term term, std::optional<NodeId> vote) {
    return codec::Writer("M").u64(term).flag(vote.has_value()).u64(vote.value_or(0)).str();
}

std::string encode_base(LogIndex base) {
    return codec::Writer("B").u64(base).str();
}

std::optional<LogIndex> decode_base(std::string_view s) {
    codec::Reader r(s);
    const auto tag = r.token();
    const auto base = r.u64();
    if (!tag || *tag != "B" || !base || !r.done()) return std::nullopt;
    return *base;
}

std::string encode_snapshot(const Snapshot& s) {
    return codec::Writer("S").u64(s.index).u64(s.term).bytes(s.data).str();
}

std::optional<Snapshot> decode_snapshot(std::string_view s) {
    codec::Reader r(s);
    const auto tag = r.token();
    const auto index = r.u64();
    const auto term = r.u64();
    const auto data = r.bytes();
    if (!tag || *tag != "S" || !index || !term || !data || !r.done()) return std::nullopt;
    return Snapshot{*index, *term, std::string(*data)};
}

struct Parsed {
    std::vector<std::string_view> payloads;
    std::vector<std::uint64_t> offsets;
    std::uint64_t good_end = 0;  // end of the last good record
};

// Given: a file of records whose last write may be torn.
// Approach: walk records from the start. Stop at the first bad one, and
//           decide whether it can be the torn tail (see file_storage.h).
Parsed parse_records(std::string_view data, const char* file) {
    Parsed p;
    std::size_t pos = 0;
    auto corrupt = [&](const std::string& what) {
        throw StorageCorruption(std::string(file) + ": " + what + " in the record at byte " +
                                std::to_string(pos) + " of " + std::to_string(data.size()));
    };
    while (pos < data.size()) {
        const std::size_t rest = data.size() - pos;
        if (rest < kHeader) break;  // torn header
        const std::uint32_t len = get_u32(data, pos);
        if (storage::crc32(data.substr(pos, 4)) != get_u32(data, pos + 4)) corrupt("bad length checksum");
        if (len > rest - kHeader) break;  // torn payload
        const std::string_view payload = data.substr(pos + kHeader, len);
        if (storage::crc32(payload) != get_u32(data, pos + 8)) {
            if (pos + kHeader + len == data.size()) break;  // the final record, torn in place
            corrupt("bad payload checksum");
        }
        p.offsets.push_back(pos);
        p.payloads.push_back(payload);
        pos += kHeader + len;
    }
    p.good_end = pos;
    return p;
}

}  // namespace

std::string encode_record(std::string_view payload) {
    std::string out;
    out.reserve(kHeader + payload.size());
    std::string len;
    put_u32(len, static_cast<std::uint32_t>(payload.size()));
    out += len;
    put_u32(out, storage::crc32(len));
    put_u32(out, storage::crc32(payload));
    out += payload;
    return out;
}

// Given: one file that was fsynced before it got its name (meta, snap).
// Approach: it can't be torn, so it must hold exactly one intact record.
std::string_view single_record(const std::string& data, const char* file) {
    const Parsed p = parse_records(data, file);
    if (p.payloads.size() != 1 || p.good_end != data.size())
        throw StorageCorruption(std::string(file) + ": expected exactly one intact record");
    return p.payloads[0];
}

// Given: files left by any earlier incarnation, possibly cut off by a crash.
// Approach: drop stale temp files, read meta and snap strictly, then recover
//           the log and make its truncated tail durable before the node can
//           act on it. If the log still holds entries the snapshot covers (a
//           crash interrupted save_snapshot), finish the rewrite now.
FileStorage::FileStorage(storage::FileSystem& fs) : fs_(fs) {
    fs_.remove(kMetaTmp);
    fs_.remove(kSnapTmp);
    fs_.remove(kLogTmp);

    if (const auto snap = fs_.read(kSnap)) {
        auto s = decode_snapshot(single_record(*snap, kSnap));
        if (!s) throw StorageCorruption(std::string(kSnap) + ": undecodable record");
        state_.snapshot = std::move(*s);
    }

    if (const auto meta = fs_.read(kMeta)) {
        codec::Reader r(single_record(*meta, kMeta));
        const auto tag = r.token();
        const auto term = r.u64();
        const auto has_vote = r.flag();
        const auto vote = r.u64();
        if (!tag || *tag != "M" || !term || !has_vote || !vote || !r.done())
            throw StorageCorruption(std::string(kMeta) + ": undecodable record");
        state_.current_term = *term;
        if (*has_vote) state_.voted_for = *vote;
    }

    const auto log = fs_.read(kLog);
    if (!log) {
        if (fs_.read(kMeta) || fs_.read(kSnap))
            throw StorageCorruption("meta or snap exists but the log is missing");
        fs_.create(kLog);
        fs_.fsync_dir();
        recovery_.created = true;
        return;
    }
    const Parsed p = parse_records(*log, kLog);
    // A base record, if any, is the first one: the rewrite fsyncs it before
    // the file gets its name, so it is never the torn tail.
    std::size_t first = 0;
    LogIndex base = 0;
    if (!p.payloads.empty() && !p.payloads[0].empty() && p.payloads[0][0] == 'B') {
        const auto b = decode_base(p.payloads[0]);
        if (!b) throw StorageCorruption(std::string(kLog) + ": undecodable base record");
        base = *b;
        first = 1;
    }
    if (base > state_.snapshot.index)
        throw StorageCorruption(std::string(kLog) + ": starts after index " + std::to_string(base) +
                                " but the snapshot only covers " + std::to_string(state_.snapshot.index));
    std::vector<LogEntry> entries;
    for (std::size_t i = first; i < p.payloads.size(); ++i) {
        auto e = decode_entry(p.payloads[i]);
        if (!e)
            throw StorageCorruption(std::string(kLog) + ": undecodable entry " + std::to_string(base + i + 1 - first));
        entries.push_back(std::move(*e));
    }
    recovery_.records = entries.size();
    recovery_.torn_bytes = log->size() - p.good_end;
    if (base < state_.snapshot.index) {
        state_.log = entries_after_snapshot(base, entries, state_.snapshot);
        rewrite_log();
        return;
    }
    state_.log = std::move(entries);
    offsets_.assign(p.offsets.begin() + static_cast<std::ptrdiff_t>(first), p.offsets.end());
    end_ = p.good_end;
    if (recovery_.torn_bytes > 0) {
        fs_.truncate(kLog, end_);
        fs_.fsync(kLog);
    }
}

// Approach: write `tmp`, fsync it, rename it over `name`, fsync the
//           directory. A crash leaves either the old file or the new one.
void FileStorage::replace(const char* tmp, const char* name, std::string_view contents) {
    fs_.create(tmp);
    fs_.append(tmp, contents);
    fs_.fsync(tmp);
    fs_.rename(tmp, name);
    fs_.fsync_dir();
}

// Approach: a base record for the snapshot's index, then every entry in
//           memory. It replaces the old log atomically, so unsynced appends
//           to the old one are durable afterwards too.
void FileStorage::rewrite_log() {
    std::string buf = encode_record(encode_base(state_.snapshot.index));
    offsets_.clear();
    for (const LogEntry& e : state_.log) {
        offsets_.push_back(buf.size());
        buf += encode_record(encode_entry(e));
    }
    replace(kLogTmp, kLog, buf);
    end_ = buf.size();
    dirty_ = false;
}

void FileStorage::save_snapshot(const Snapshot& snapshot) {
    replace(kSnapTmp, kSnap, encode_record(encode_snapshot(snapshot)));
    state_.log = entries_after_snapshot(state_.snapshot.index, state_.log, snapshot);
    state_.snapshot = snapshot;
    rewrite_log();
}

void FileStorage::save_term_and_vote(Term term, std::optional<NodeId> voted_for) {
    replace(kMetaTmp, kMeta, encode_record(encode_meta(term, voted_for)));
    state_.current_term = term;
    state_.voted_for = voted_for;
}

void FileStorage::write_log(LogIndex keep, std::span<const LogEntry> entries) {
    if (keep > state_.last_index()) throw std::out_of_range("FileStorage::write_log: keep > size");
    if (keep < state_.snapshot.index)
        throw std::out_of_range("FileStorage::write_log: keep is inside the snapshot");
    if (keep < state_.last_index()) {
        const LogIndex kept = keep - state_.snapshot.index;  // entries kept after the snapshot
        end_ = offsets_[kept];
        fs_.truncate(kLog, end_);
        offsets_.resize(kept);
        state_.log.resize(kept);
        dirty_ = true;
    }
    if (entries.empty()) return;
    std::string buf;
    for (const LogEntry& e : entries) {
        offsets_.push_back(end_ + buf.size());
        buf += encode_record(encode_entry(e));
    }
    fs_.append(kLog, buf);
    end_ += buf.size();
    state_.log.insert(state_.log.end(), entries.begin(), entries.end());
    dirty_ = true;
}

void FileStorage::sync() {
    if (!dirty_) return;
    fs_.fsync(kLog);
    dirty_ = false;
}

}  // namespace quorum::raft
