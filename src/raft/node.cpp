#include "quorum/raft/node.h"

#include <algorithm>
#include <span>
#include <string>
#include <stdexcept>
#include <utility>

namespace quorum::raft {

void validate(const RaftConfig& c) {
    if (c.heartbeat_interval < 1)
        throw std::invalid_argument("RaftConfig: heartbeat_interval must be >= 1");
    if (c.heartbeat_interval >= c.election_timeout_min)
        throw std::invalid_argument("RaftConfig: heartbeat_interval must be < election_timeout_min");
    if (c.election_timeout_min > c.election_timeout_max)
        throw std::invalid_argument("RaftConfig: election_timeout_min > election_timeout_max");
    if (c.max_entries_per_append < 1)
        throw std::invalid_argument("RaftConfig: max_entries_per_append must be >= 1");
}

namespace {

std::vector<NodeId> sorted_peers(NodeId self, std::vector<NodeId> peers) {
    std::sort(peers.begin(), peers.end());
    if (std::adjacent_find(peers.begin(), peers.end()) != peers.end())
        throw std::invalid_argument("RaftNode: duplicate peer id");
    if (std::binary_search(peers.begin(), peers.end(), self))
        throw std::invalid_argument("RaftNode: peers must not include self");
    return peers;
}

}  // namespace

RaftNode::RaftNode(NodeId id, std::vector<NodeId> peers, RaftConfig config, Storage& storage,
                   SendFn send, sim::Rng rng, ApplyFn apply, SnapshotHooks hooks)
    : id_(id),
      peers_(sorted_peers(id, std::move(peers))),
      config_(config),
      storage_(storage),
      send_(std::move(send)),
      apply_(std::move(apply)),
      hooks_(std::move(hooks)),
      rng_(rng) {
    validate(config_);
    PersistentState s = storage_.load();
    current_term_ = s.current_term;
    voted_for_ = s.voted_for;
    snapshot_ = std::move(s.snapshot);
    log_ = std::move(s.log);
    commit_index_ = last_applied_ = snapshot_.index;  // a snapshot holds only committed entries
    reset_election_timer();
}

Term RaftNode::term_at(LogIndex index) const {
    if (index == snapshot_.index) return snapshot_.term;
    return entry(index).term;
}

const LogEntry& RaftNode::entry(LogIndex index) const {
    if (index <= snapshot_.index || index > last_log_index())
        throw std::out_of_range("RaftNode: index " + std::to_string(index) + " is not in the log");
    return log_[index - snapshot_.index - 1];
}

// Given: Figure 2: a follower or candidate starts an election when its
//        timeout elapses, and a leader sends heartbeats during idle periods.
// Approach: one counter per timer, incremented once per tick.
void RaftNode::tick() {
    snapshot_tick();
    if (role_ == Role::Leader) {
        if (++heartbeat_elapsed_ >= config_.heartbeat_interval) broadcast_append();
        return;
    }
    if (++election_elapsed_ >= election_timeout_) start_election();
}

// Given: "If RPC request or response contains term T > currentTerm: set
//        currentTerm = T, convert to follower" (Figure 2, all servers).
// Approach: apply that rule once, centrally, before dispatching by type.
//           Every handler then only sees term <= currentTerm.
void RaftNode::receive(NodeId from, std::string_view payload) {
    if (!is_peer(from)) return;
    const auto msg = decode(payload);
    if (!msg) return;
    if (term_of(*msg) > current_term_) step_down(term_of(*msg));
    std::visit([&](const auto& m) { handle(from, m); }, *msg);
}

// Given: §7: each server snapshots independently, covering only applied (so
//        committed) entries.
// Approach: install the snapshot taken at the previous tick, if it is still
//           ahead of the current one (a leader's snapshot may have overtaken
//           it). Then, once threshold entries have been applied past the
//           snapshot, take a new one at lastApplied.
void RaftNode::snapshot_tick() {
    if (config_.snapshot_threshold == 0) return;
    if (pending_snapshot_ && pending_snapshot_->index > snapshot_.index) {
        Snapshot s = std::move(*pending_snapshot_);
        pending_snapshot_.reset();
        compact_to(std::move(s));
        ++snapshots_taken_;
    }
    pending_snapshot_.reset();
    if (last_applied_ - snapshot_.index >= config_.snapshot_threshold)
        pending_snapshot_ = Snapshot{last_applied_, term_at(last_applied_), hooks_.take ? hooks_.take() : ""};
}

// Approach: persist first, then drop the same entries from memory, using the
//           storage's rule for what survives.
void RaftNode::compact_to(Snapshot s) {
    storage_.save_snapshot(s);
    log_ = entries_after_snapshot(snapshot_.index, log_, s);
    snapshot_ = std::move(s);
}

ProposeResult RaftNode::propose(std::string command) {
    if (role_ != Role::Leader) return NotLeader{leader_id_};
    LogEntry fresh{current_term_, std::move(command)};
    storage_.write_log(last_log_index(), std::span<const LogEntry>(&fresh, 1));
    log_.push_back(std::move(fresh));
    const Proposed result{last_log_index(), current_term_};
    advance_leader_commit();  // a single-node cluster commits at once
    broadcast_append();
    return result;
}

// Given: §5.2 + §5.4.1: grant if the term is current, we haven't voted for
//        someone else this term, and the candidate's log is at least as
//        up-to-date as ours: a higher last term, or the same last term and
//        at least as long.
// Approach: persist the vote before replying. Granting resets the election
//           timer (Figure 2, followers).
void RaftNode::handle(NodeId from, const RequestVote& m) {
    const bool log_ok = m.last_log_term > last_log_term() ||
                        (m.last_log_term == last_log_term() && m.last_log_index >= last_log_index());
    const bool can_vote = !voted_for_ || *voted_for_ == m.candidate_id;
    bool granted = false;
    if (m.term == current_term_ && can_vote && log_ok) {
        if (voted_for_ != m.candidate_id) {
            voted_for_ = m.candidate_id;
            persist_term_and_vote();
        }
        reset_election_timer();
        granted = true;
    }
    send(from, RequestVoteReply{current_term_, granted});
}

// Given: a candidate wins once it holds votes from a majority of the full
//        cluster in its current term.
// Approach: ignore replies from older terms and from any role but candidate.
//           votes_ is a set, so a duplicated grant can't be counted twice.
void RaftNode::handle(NodeId from, const RequestVoteReply& m) {
    if (role_ != Role::Candidate || m.term != current_term_ || !m.vote_granted) return;
    votes_.insert(from);
    if (has_majority()) become_leader();
}

// Given: Figure 2, AppendEntries receiver, plus a network that duplicates and
//        reorders messages.
// Approach:
//   1. Reject a stale term. A candidate of the same term yields to the leader.
//   2. Reject if the log has no entry at prevLogIndex with prevLogTerm. The
//      reply carries our log length as a backtracking hint.
//   3. Skip entries we already hold with the same term. Truncate only at the
//      first conflicting term, then append the rest. A duplicated or stale
//      request from this leader therefore never removes entries: it is a
//      no-op, so handling is idempotent.
//   4. Persist before replying. Advance commitIndex to
//      min(leaderCommit, last index this request proved), never backwards.
void RaftNode::handle(NodeId from, const AppendEntries& m) {
    if (m.term < current_term_) {
        send(from, AppendEntriesReply{current_term_, false, 0, last_log_index()});
        return;
    }
    if (role_ == Role::Leader) {
        // Two leaders in one term would violate election safety. Election
        // safety says this can't happen, so reject without changing state.
        send(from, AppendEntriesReply{current_term_, false, 0, last_log_index()});
        return;
    }
    follow(m.leader_id);

    // Entries up to our snapshot are committed, so a current leader holds the
    // same ones (Leader Completeness). Skip the part of the request they cover.
    LogIndex prev = m.prev_log_index;
    std::span<const LogEntry> entries(m.entries);
    if (prev < snapshot_.index) {
        const LogIndex skip = snapshot_.index - prev;
        if (skip > entries.size()) {
            send(from, AppendEntriesReply{current_term_, true, snapshot_.index, last_log_index()});
            return;
        }
        if (entries[skip - 1].term != snapshot_.term)
            throw std::logic_error("RaftNode: leader's entry at the snapshot index has another term");
        prev = snapshot_.index;
        entries = entries.subspan(skip);
    } else if (prev > last_log_index() || term_at(prev) != m.prev_log_term) {
        send(from, AppendEntriesReply{current_term_, false, 0, last_log_index()});
        return;
    }

    std::size_t k = 0;
    for (; k < entries.size(); ++k) {
        const LogIndex index = prev + 1 + k;
        if (index > last_log_index() || term_at(index) != entries[k].term) break;
    }
    if (k < entries.size()) {
        const LogIndex keep = prev + k;
        if (keep < last_log_index()) {
            // Committed entries are never in conflict with a current leader
            // (Leader Completeness). Hitting this is a safety bug.
            if (keep < commit_index_)
                throw std::logic_error("RaftNode: conflict truncation below commitIndex");
            ++truncations_;
            truncated_entries_ += last_log_index() - keep;
        }
        const auto fresh = entries.subspan(k);
        storage_.write_log(keep, fresh);
        log_.resize(keep - snapshot_.index);
        log_.insert(log_.end(), fresh.begin(), fresh.end());
    }

    const LogIndex proven = prev + entries.size();
    if (m.leader_commit > commit_index_)
        commit_index_ = std::max(commit_index_, std::min(m.leader_commit, proven));
    apply_committed();
    send(from, AppendEntriesReply{current_term_, true, proven, last_log_index()});
}

// Given: replies can be duplicated, reordered or stale (from earlier requests
//        of this same term).
// Approach: matchIndex only moves forward, and nextIndex stays above it. On
//           failure, back up one entry, or straight to just past the
//           follower's log if that is shorter, but never at or below
//           matchIndex. Then resend at once instead of waiting for the
//           heartbeat.
void RaftNode::handle(NodeId from, const AppendEntriesReply& m) {
    if (role_ != Role::Leader || m.term != current_term_) return;
    LogIndex& match = match_index_.at(from);
    LogIndex& next = next_index_.at(from);
    if (m.success) {
        match = std::max(match, std::min(m.match_index, last_log_index()));
        next = std::max(next, match + 1);
        advance_leader_commit();
        if (next <= last_log_index()) send_append(from);
    } else {
        const LogIndex decremented = next > 1 ? next - 1 : 1;
        next = std::max(match + 1, std::min(decremented, m.last_log_index + 1));
        send_append(from);
    }
}

// Given: Figure 13, InstallSnapshot receiver, with duplicated and reordered
//        messages.
// Approach:
//   1. Reject a stale term, like AppendEntries.
//   2. A snapshot at or below commitIndex adds nothing: those entries are
//      already here and committed. Acknowledge it unchanged.
//   3. Otherwise persist it, keeping the log after it only if the log holds
//      its last entry with the same term, then hand it to the state machine.
//      commitIndex and lastApplied move up to it.
void RaftNode::handle(NodeId from, const InstallSnapshot& m) {
    if (m.term < current_term_ || role_ == Role::Leader) {
        send(from, InstallSnapshotReply{current_term_, 0});
        return;
    }
    follow(m.leader_id);
    if (m.last_included_index <= commit_index_) {
        send(from, InstallSnapshotReply{current_term_, m.last_included_index});
        return;
    }
    Snapshot s{m.last_included_index, m.last_included_term, m.data};
    const LogIndex dropped = last_log_index() - std::min(last_log_index(), s.index);
    compact_to(std::move(s));
    if (log_.empty() && dropped > 0) {
        ++truncations_;  // uncommitted entries after the snapshot conflicted
        truncated_entries_ += dropped;
    }
    pending_snapshot_.reset();
    commit_index_ = last_applied_ = snapshot_.index;
    ++snapshots_installed_;
    if (hooks_.restore) hooks_.restore(snapshot_);
    send(from, InstallSnapshotReply{current_term_, snapshot_.index});
}

// Approach: the same forward-only bookkeeping as an AppendEntries success.
void RaftNode::handle(NodeId from, const InstallSnapshotReply& m) {
    if (role_ != Role::Leader || m.term != current_term_ || m.match_index == 0) return;
    LogIndex& match = match_index_.at(from);
    LogIndex& next = next_index_.at(from);
    match = std::max(match, std::min(m.match_index, last_log_index()));
    next = std::max(next, match + 1);
    advance_leader_commit();
    if (next <= last_log_index()) send_append(from);
}

// Approach: a valid AppendEntries or InstallSnapshot from the leader of our
//           term: a candidate yields, and the election timer restarts.
void RaftNode::follow(NodeId leader) {
    role_ = Role::Follower;
    leader_id_ = leader;
    reset_election_timer();
}

// Given: Figure 2, candidates: increment currentTerm, vote for self, reset the
//        election timer, and send RequestVote to all other servers.
// Approach: persist term and vote before any RequestVote leaves the node.
void RaftNode::start_election() {
    role_ = Role::Candidate;
    ++current_term_;
    voted_for_ = id_;
    leader_id_.reset();
    persist_term_and_vote();
    votes_ = {id_};
    reset_election_timer();
    if (has_majority()) {  // single-node cluster
        become_leader();
        return;
    }
    const RequestVote rv{current_term_, id_, last_log_index(), last_log_term()};
    for (NodeId peer : peers_) send(peer, rv);
}

// Approach: nextIndex starts just past our last entry and matchIndex at 0
//           (Figure 2, volatile leader state). The no-op (§8) is appended
//           after nextIndex is set, so the first AppendEntries round, sent at
//           once to assert leadership (§5.2), already carries it.
void RaftNode::become_leader() {
    role_ = Role::Leader;
    leader_id_ = id_;
    votes_.clear();
    for (NodeId peer : peers_) {
        next_index_[peer] = last_log_index() + 1;
        match_index_[peer] = 0;
    }
    if (config_.append_noop_on_election) {
        const LogEntry noop = LogEntry::noop(current_term_);
        storage_.write_log(last_log_index(), std::span<const LogEntry>(&noop, 1));
        log_.push_back(noop);
        advance_leader_commit();  // a single-node cluster commits at once
    }
    broadcast_append();
}

// Given: a higher term was observed.
// Approach: adopt it, clear the vote and become a follower. A deposed leader
//           re-arms its election timer, which wasn't running while it led. A
//           candidate keeps its running timer, as in Figure 2.
void RaftNode::step_down(Term term) {
    const bool was_leader = role_ == Role::Leader;
    current_term_ = term;
    voted_for_.reset();
    role_ = Role::Follower;
    leader_id_.reset();
    votes_.clear();
    persist_term_and_vote();
    if (was_leader) reset_election_timer();
}

void RaftNode::broadcast_append() {
    heartbeat_elapsed_ = 0;
    for (NodeId peer : peers_) send_append(peer);
}

// Approach: send everything from nextIndex up to max_entries_per_append
//           entries. With nothing to send it is a heartbeat that still
//           carries prevLogIndex/prevLogTerm and leaderCommit. If nextIndex
//           is inside the snapshot, send the snapshot instead.
void RaftNode::send_append(NodeId peer) {
    LogIndex& next = next_index_.at(peer);
    next = std::min(next, last_log_index() + 1);
    if (next <= snapshot_.index) {
        // The entries this follower needs are gone: send the snapshot (§7).
        send(peer, InstallSnapshot{current_term_, id_, snapshot_.index, snapshot_.term, snapshot_.data});
        return;
    }
    const LogIndex prev = next - 1;
    AppendEntries ae{current_term_, id_, prev, term_at(prev), commit_index_, {}};
    const LogIndex last = std::min<LogIndex>(last_log_index(), prev + config_.max_entries_per_append);
    for (LogIndex i = next; i <= last; ++i) ae.entries.push_back(entry(i));
    send(peer, ae);
}

// Given: §5.4.2 and Figure 8: replica counting can only commit an entry from
//        the leader's current term. Older entries commit indirectly, through
//        Log Matching, once a current-term entry above them commits.
// Approach: scan down from the last entry. Terms never decrease along the
//           log, so the first older-term entry ends the scan.
void RaftNode::advance_leader_commit() {
    for (LogIndex n = last_log_index(); n > commit_index_; --n) {
        if (term_at(n) != current_term_) break;
        std::size_t replicas = 1;  // the leader itself
        for (NodeId peer : peers_)
            if (match_index_.at(peer) >= n) ++replicas;
        if (replicas * 2 > cluster_size()) {
            commit_index_ = n;
            apply_committed();
            return;
        }
    }
}

// Approach: apply strictly in index order, each entry once per incarnation.
void RaftNode::apply_committed() {
    while (last_applied_ < commit_index_) {
        ++last_applied_;
        if (apply_) apply_(last_applied_, entry(last_applied_));
    }
}

// Approach: a fresh timeout, uniform in [min, max], for every reset (§5.2).
//           This keeps split votes from repeating in lockstep.
void RaftNode::reset_election_timer() {
    election_elapsed_ = 0;
    election_timeout_ = rng_.uniform(config_.election_timeout_min, config_.election_timeout_max);
}

void RaftNode::persist_term_and_vote() {
    storage_.save_term_and_vote(current_term_, voted_for_);
}

void RaftNode::send(NodeId to, const RaftMessage& msg) {
    send_(to, encode(msg));
}

bool RaftNode::has_majority() const {
    return votes_.size() * 2 > cluster_size();
}

bool RaftNode::is_peer(NodeId id) const {
    return std::binary_search(peers_.begin(), peers_.end(), id);
}

}  // namespace quorum::raft
