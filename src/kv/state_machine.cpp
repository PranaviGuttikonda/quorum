#include "quorum/kv/state_machine.h"

#include <stdexcept>

#include "quorum/codec/text.h"

namespace quorum::kv {

std::optional<Applied> KvStateMachine::apply(LogIndex index, const raft::LogEntry& entry) {
    if (index != last_applied_ + 1) throw std::logic_error("KvStateMachine: applied out of order");
    last_applied_ = index;

    if (entry.is_noop()) {
        ++stats_.noops;
        return std::nullopt;
    }
    const auto cmd = decode_command(entry.command);
    if (!cmd) {
        ++stats_.malformed;
        return std::nullopt;
    }
    Session& s = sessions_[cmd->client];
    if (cmd->seq < s.seq) {
        ++stats_.stale;
        return std::nullopt;
    }
    if (cmd->seq == s.seq) {
        ++stats_.duplicates;
        return Applied{cmd->client, cmd->seq, s.result, true};
    }
    const Result r = execute(*cmd);
    s = Session{cmd->seq, r};
    executions_.push_back(Execution{index, *cmd, r});
    ++stats_.executed;
    return Applied{cmd->client, cmd->seq, r, false};
}

Result KvStateMachine::execute(const Command& c) {
    const auto it = data_.find(c.key);
    const std::optional<std::string> current =
        it == data_.end() ? std::nullopt : std::optional<std::string>{it->second};
    switch (c.op) {
        case Op::Put:
            data_[c.key] = c.value;
            return Result{true, std::nullopt};
        case Op::Get:
            return Result{true, current};
        case Op::Delete:
            if (it != data_.end()) data_.erase(it);
            return Result{current.has_value(), std::nullopt};
        case Op::Cas:
            if (current == c.expected) {
                data_[c.key] = c.value;
                return Result{true, current};
            }
            return Result{false, current};
    }
    return Result{};
}

std::optional<Result> KvStateMachine::cached(ClientId client, Seq seq) const {
    const auto it = sessions_.find(client);
    if (it == sessions_.end() || it->second.seq != seq) return std::nullopt;
    return it->second.result;
}

bool KvStateMachine::is_stale(ClientId client, Seq seq) const {
    const auto it = sessions_.find(client);
    return it != sessions_.end() && seq < it->second.seq;
}

namespace {

void write_result(codec::Writer& w, const Result& r) {
    w.flag(r.ok).optional_bytes(r.value);
}

std::optional<Result> read_result(codec::Reader& r) {
    const auto ok = r.flag();
    const auto value = r.optional_bytes();
    if (!ok || !value) return std::nullopt;
    return Result{*ok, *value};
}

}  // namespace

// Format: KVS <lastApplied>
//             <n> n times: <key> <value>
//             <n> n times: <client> <seq> <ok> <value?>
//             <n> n times: <index> <command> <ok> <value?>
std::string KvStateMachine::encode_snapshot() const {
    codec::Writer w("KVS");
    w.u64(last_applied_).u64(data_.size());
    for (const auto& [k, v] : data_) w.bytes(k).bytes(v);
    w.u64(sessions_.size());
    for (const auto& [client, s] : sessions_) {
        w.u64(client).u64(s.seq);
        write_result(w, s.result);
    }
    w.u64(executions_.size());
    for (const Execution& e : executions_) {
        w.u64(e.index).bytes(encode(e.command));
        write_result(w, e.result);
    }
    return w.str();
}

// Approach: decode into fresh containers and swap them in only when the
//           whole record parsed, so a bad snapshot changes nothing.
void KvStateMachine::restore(LogIndex index, std::string_view data) {
    auto bad = [](const char* what) { throw std::invalid_argument(std::string("KvStateMachine::restore: ") + what); };
    codec::Reader r(data);
    const auto tag = r.token();
    const auto applied = r.u64();
    if (!tag || *tag != "KVS" || !applied) bad("bad header");
    if (*applied != index) bad("snapshot was taken at another index");

    std::map<std::string, std::string> kv;
    const auto nkv = r.u64();
    if (!nkv) bad("bad key count");
    for (std::uint64_t i = 0; i < *nkv; ++i) {
        const auto k = r.bytes();
        const auto v = r.bytes();
        if (!k || !v) bad("bad key or value");
        kv.emplace(std::string(*k), std::string(*v));
    }
    std::map<ClientId, Session> sessions;
    const auto ns = r.u64();
    if (!ns) bad("bad session count");
    for (std::uint64_t i = 0; i < *ns; ++i) {
        const auto client = r.u64();
        const auto seq = r.u64();
        if (!client || !seq) bad("bad session");
        const auto result = read_result(r);
        if (!result) bad("bad session result");
        sessions.emplace(*client, Session{*seq, *result});
    }
    std::vector<Execution> executions;
    const auto ne = r.u64();
    if (!ne) bad("bad execution count");
    for (std::uint64_t i = 0; i < *ne; ++i) {
        const auto at = r.u64();
        const auto cmd_bytes = r.bytes();
        if (!at || !cmd_bytes) bad("bad execution");
        const auto cmd = decode_command(*cmd_bytes);
        const auto result = read_result(r);
        if (!cmd || !result) bad("bad execution command or result");
        executions.push_back(Execution{*at, *cmd, *result});
    }
    if (!r.done()) bad("trailing bytes");

    data_ = std::move(kv);
    sessions_ = std::move(sessions);
    executions_ = std::move(executions);
    last_applied_ = index;
}

}  // namespace quorum::kv
