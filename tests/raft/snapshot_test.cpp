// Given: snapshots and log compaction (§7) touch the codec, both storages,
//        the node's log indexing, InstallSnapshot, and the KV state machine.
// Approach: one focused test per rule, plus two cluster scenarios: a follower
//           that was down while the leader compacted catches up through
//           InstallSnapshot, and a whole cluster on SimDisk restarts from its
//           snapshots. The fuzz suites cover the same paths under faults.

#include <algorithm>
#include <cstdint>
#include <string>
#include <vector>

#include "harness.h"
#include "node_harness.h"
#include "quorum/kv/cluster.h"
#include "quorum/kv/state_machine.h"
#include "quorum/raft/file_storage.h"
#include "quorum/raft/invariants.h"
#include "quorum/sim/disk.h"
#include "sim_disks.h"

using namespace quorum::raft;
using quorum::raft::testing::NodeHarness;
using quorum::sim::DiskCrash;
using quorum::sim::SimDisk;

namespace {

std::vector<LogEntry> entries(Term term, int n, const std::string& tag) {
    std::vector<LogEntry> out;
    for (int i = 0; i < n; ++i) out.emplace_back(term, tag + std::to_string(i));
    return out;
}

}  // namespace

// ---------- messages ----------

TEST(snapshot_messages_round_trip_and_reject_truncation) {
    const InstallSnapshot is{7, 3, 42, 6, std::string("a b\n\0c", 6)};
    const InstallSnapshotReply isr{7, 42};
    CHECK(decode(encode(is)) == RaftMessage{is});
    CHECK(decode(encode(isr)) == RaftMessage{isr});
    CHECK_EQ(term_of(is), Term{7});
    const std::string full = encode(is);
    for (std::size_t len = 0; len < full.size(); ++len) CHECK(!decode(full.substr(0, len)));
    CHECK(!decode(full + " "));
}

// ---------- storage ----------

TEST(snapshot_memory_storage_keeps_the_suffix_only_when_it_matches) {
    MemoryStorage s;
    s.write_log(0, entries(1, 5, "a"));  // indices 1..5, term 1
    s.save_snapshot(Snapshot{3, 1, "s3"});
    CHECK_EQ(s.load().snapshot.index, LogIndex{3});
    CHECK_EQ(s.load().log.size(), std::size_t{2});  // 4 and 5 survive
    CHECK_EQ(s.load().last_index(), LogIndex{5});
    CHECK_THROWS(s.write_log(2, entries(2, 1, "x")));  // inside the snapshot
    s.write_log(4, entries(2, 1, "b"));                // replaces 5
    CHECK((s.load().log == std::vector<LogEntry>{{1, "a3"}, {2, "b0"}}));

    // A snapshot whose last entry has another term than ours: drop the log.
    s.save_snapshot(Snapshot{5, 9, "s5"});
    CHECK(s.load().log.empty());
    CHECK_EQ(s.load().last_index(), LogIndex{5});
    // A snapshot beyond the log: also drop it.
    s.write_log(5, entries(9, 1, "c"));
    s.save_snapshot(Snapshot{10, 9, "s10"});
    CHECK(s.load().log.empty());
    CHECK_THROWS(s.save_snapshot(Snapshot{4, 1, "old"}));  // older than what we hold
}

TEST(snapshot_file_storage_survives_a_reboot) {
    SimDisk d(1);
    {
        FileStorage s(d);
        s.write_log(0, entries(1, 6, "a"));
        s.sync();
        s.save_snapshot(Snapshot{4, 1, "state at 4"});
        s.write_log(6, entries(2, 2, "b"));
        s.sync();
    }
    d.power_loss();
    d.power_on();
    FileStorage again(d);
    const PersistentState p = again.load();
    CHECK((p.snapshot == Snapshot{4, 1, "state at 4"}));
    CHECK((p.log == std::vector<LogEntry>{{1, "a4"}, {1, "a5"}, {2, "b0"}, {2, "b1"}}));
    // Truncation still lands on record boundaries after the base record.
    again.write_log(5, entries(3, 1, "c"));
    again.sync();
    d.power_loss();
    d.power_on();
    CHECK((FileStorage(d).load().log == std::vector<LogEntry>{{1, "a4"}, {3, "c0"}}));
}

// Given: save_snapshot is several disk calls (snap.tmp, rename, log.tmp,
//        rename, fsyncs), and power can fail in any of them.
// Approach: for every crash point, recovery must give either the old state
//           or the new one, never a mix. Unsynced appends may be lost, so the
//           log is synced before the snapshot.
TEST(snapshot_file_storage_recovers_from_a_crash_at_every_step) {
    const Snapshot snap{4, 1, "state at 4"};
    const std::vector<LogEntry> all = entries(1, 7, "a");
    const std::vector<LogEntry> after(all.begin() + 4, all.end());
    std::uint64_t old_seen = 0, new_seen = 0;
    for (std::uint64_t crash_at = 0; crash_at < 16; ++crash_at) {
        for (std::uint64_t seed = 1; seed <= 20; ++seed) {
            SimDisk d(seed);
            {
                FileStorage s(d);
                s.write_log(0, all);
                s.sync();
                d.crash_after(crash_at);
                try {
                    s.save_snapshot(snap);
                } catch (const DiskCrash&) {
                }
            }
            d.power_loss();
            d.power_on();
            const PersistentState p = FileStorage(d).load();
            if (p.snapshot.index == 0) {
                CHECK(p.log == all);
                ++old_seen;
            } else {
                CHECK(p.snapshot == snap);
                CHECK(p.log == after);
                ++new_seen;
            }
            // Whatever recovery chose is itself durable.
            d.power_loss();
            d.power_on();
            CHECK(FileStorage(d).load() == p);
        }
    }
    CHECK(old_seen > 0);
    CHECK(new_seen > 0);
}

// ---------- the node ----------

namespace {

// A leader whose log holds `n` applied entries, all acknowledged by peers 2
// and 3, after the snapshot at lastApplied has been taken and installed.
void leader_with_snapshot(NodeHarness& h, int n) {
    h.config.snapshot_threshold = static_cast<LogIndex>(n);
    h.hooks.take = [&h] { return "applied " + std::to_string(h.applied.size()); };
    h.boot();
    h.make_leader();
    for (int i = 0; i < n; ++i) h.node->propose("c" + std::to_string(i));
    const Term t = h.node->current_term();
    for (NodeId p : {NodeId{2}, NodeId{3}})
        h.deliver(p, AppendEntriesReply{t, true, static_cast<LogIndex>(n), static_cast<LogIndex>(n)});
    h.outbox.clear();
    h.tick();  // takes the snapshot
    h.tick();  // compacts to it
    h.outbox.clear();
}

}  // namespace

TEST(snapshot_node_compacts_one_tick_after_taking_it) {
    NodeHarness h;
    h.config.snapshot_threshold = 3;
    h.hooks.take = [&h] { return "applied " + std::to_string(h.applied.size()); };
    h.boot();
    h.make_leader();
    for (int i = 0; i < 4; ++i) h.node->propose("c" + std::to_string(i));
    const Term t = h.node->current_term();
    for (NodeId p : {NodeId{2}, NodeId{3}}) h.deliver(p, AppendEntriesReply{t, true, 4, 4});
    CHECK_EQ(h.node->last_applied(), LogIndex{4});
    h.tick();
    CHECK_EQ(h.node->snapshot_index(), LogIndex{0});  // taken, not yet installed
    h.tick();
    CHECK_EQ(h.node->snapshot_index(), LogIndex{4});
    CHECK_EQ(h.node->snapshot().data, std::string("applied 4"));
    CHECK(h.node->log().empty());
    CHECK_EQ(h.node->last_log_index(), LogIndex{4});
    CHECK_EQ(h.node->last_log_term(), t);
    CHECK_EQ(h.node->snapshots_taken(), std::uint64_t{1});
    CHECK_EQ(h.storage.load().snapshot.index, LogIndex{4});
    // New entries keep absolute indices.
    const auto r = h.node->propose("next");
    CHECK((std::get<Proposed>(r) == Proposed{5, t}));
}

TEST(snapshot_leader_sends_it_to_a_follower_that_needs_compacted_entries) {
    NodeHarness h;
    leader_with_snapshot(h, 5);
    const Term t = h.node->current_term();
    // Peer 4 rejects with an empty log: everything it needs is compacted.
    h.deliver(4, AppendEntriesReply{t, false, 0, 0});
    const auto sent = h.take<InstallSnapshot>();
    CHECK_EQ(sent.size(), std::size_t{1});
    CHECK_EQ(sent[0].first, NodeId{4});
    CHECK((sent[0].second == InstallSnapshot{t, 1, 5, t, "applied 5"}));
    // Its ack moves matchIndex and nextIndex past the snapshot.
    h.deliver(4, InstallSnapshotReply{t, 5});
    CHECK_EQ(h.node->match_index(4), LogIndex{5});
    CHECK_EQ(h.node->next_index(4), LogIndex{6});
    // A stale rejection (match 0) changes nothing.
    h.deliver(4, InstallSnapshotReply{t, 0});
    CHECK_EQ(h.node->match_index(4), LogIndex{5});
}

TEST(snapshot_follower_installs_one_beyond_its_log) {
    NodeHarness h;
    std::vector<Snapshot> restored;
    h.hooks.restore = [&](const Snapshot& s) { restored.push_back(s); };
    h.preload(3, std::nullopt, entries(1, 2, "a"));
    h.deliver(2, InstallSnapshot{3, 2, 10, 3, "ten"});
    CHECK_EQ(h.node->snapshot_index(), LogIndex{10});
    CHECK(h.node->log().empty());
    CHECK_EQ(h.node->commit_index(), LogIndex{10});
    CHECK_EQ(h.node->last_applied(), LogIndex{10});
    CHECK_EQ(h.node->leader_id(), std::optional<NodeId>{2});
    CHECK((restored == std::vector<Snapshot>{{10, 3, "ten"}}));
    CHECK((h.storage.load().snapshot == Snapshot{10, 3, "ten"}));
    const auto replies = h.take<InstallSnapshotReply>();
    CHECK((replies.size() == 1 && replies[0].second == InstallSnapshotReply{3, 10}));
    // After a reboot the node starts from the snapshot.
    h.boot();
    CHECK_EQ(h.node->commit_index(), LogIndex{10});
    CHECK_EQ(h.node->last_log_index(), LogIndex{10});
}

TEST(snapshot_follower_keeps_entries_after_a_matching_snapshot) {
    NodeHarness h;
    h.hooks.restore = [](const Snapshot&) {};
    h.preload(2, std::nullopt, {{1, "a"}, {1, "b"}, {2, "c"}, {2, "d"}});
    h.deliver(2, InstallSnapshot{2, 2, 3, 2, "three"});
    CHECK_EQ(h.node->snapshot_index(), LogIndex{3});
    CHECK((h.node->log() == std::vector<LogEntry>{{2, "d"}}));
    CHECK_EQ(h.node->last_log_index(), LogIndex{4});
    CHECK_EQ(h.node->commit_index(), LogIndex{3});  // 4 isn't known committed
}

TEST(snapshot_follower_acks_a_stale_one_without_changing_anything) {
    NodeHarness h;
    h.preload(2, std::nullopt, entries(1, 4, "a"));
    h.deliver(2, AppendEntries{2, 2, 4, 1, 4, {}});  // commits all 4
    CHECK_EQ(h.node->commit_index(), LogIndex{4});
    h.outbox.clear();
    h.deliver(2, InstallSnapshot{2, 2, 3, 1, "three"});  // a delayed copy
    CHECK_EQ(h.node->snapshot_index(), LogIndex{0});
    CHECK_EQ(h.node->log().size(), std::size_t{4});
    const auto replies = h.take<InstallSnapshotReply>();
    CHECK((replies.size() == 1 && replies[0].second == InstallSnapshotReply{2, 3}));
    // A stale term is refused with match 0.
    h.deliver(3, InstallSnapshot{1, 3, 9, 1, "old"});
    const auto refused = h.take<InstallSnapshotReply>();
    CHECK((refused.size() == 1 && refused[0].second == InstallSnapshotReply{2, 0}));
}

TEST(snapshot_follower_skips_append_entries_its_snapshot_covers) {
    NodeHarness h;
    h.hooks.restore = [](const Snapshot&) {};
    h.preload(2, std::nullopt, {});
    h.deliver(2, InstallSnapshot{2, 2, 3, 1, "three"});
    h.outbox.clear();
    // A delayed AppendEntries for 2..5: 2 and 3 are in the snapshot.
    h.deliver(2, AppendEntries{2, 2, 1, 1, 5, {{1, "b"}, {1, "c"}, {2, "d"}, {2, "e"}}});
    CHECK((h.node->log() == std::vector<LogEntry>{{2, "d"}, {2, "e"}}));
    CHECK_EQ(h.node->commit_index(), LogIndex{5});
    auto acks = h.take<AppendEntriesReply>();
    CHECK((acks.size() == 1 && acks[0].second == AppendEntriesReply{2, true, 5, 5}));
    // One that ends inside the snapshot is acknowledged up to the snapshot.
    h.deliver(2, AppendEntries{2, 2, 0, 0, 5, {{1, "a"}}});
    acks = h.take<AppendEntriesReply>();
    CHECK((acks.size() == 1 && acks[0].second == AppendEntriesReply{2, true, 3, 5}));
    CHECK_EQ(h.node->last_log_index(), LogIndex{5});
}

// ---------- the KV state machine ----------

TEST(snapshot_kv_state_machine_round_trips) {
    using namespace quorum::kv;
    KvStateMachine a;
    a.apply(1, LogEntry(1, encode(Command::put(1, 1, "k", "v"))));
    a.apply(2, LogEntry::noop(2));
    a.apply(3, LogEntry(2, encode(Command::cas(2, 1, "k", std::string("v"), "w"))));
    a.apply(4, LogEntry(2, encode(Command::get(1, 2, "k"))));
    const std::string snap = a.encode_snapshot();

    KvStateMachine b;
    b.restore(4, snap);
    CHECK(b.data() == a.data());
    CHECK(b.sessions() == a.sessions());
    CHECK(b.executions() == a.executions());
    CHECK_EQ(b.last_applied(), LogIndex{4});
    // Dedup survives the snapshot: a retried seq returns the cached result.
    CHECK(b.cached(2, 1) == a.cached(2, 1));
    const auto again = b.apply(5, LogEntry(2, encode(Command::cas(2, 1, "k", std::string("v"), "w"))));
    CHECK(again && again->duplicate);

    KvStateMachine c;
    CHECK_THROWS(c.restore(3, snap));  // taken at another index
    CHECK_THROWS(c.restore(4, snap.substr(0, snap.size() - 1)));
    CHECK_THROWS(c.restore(4, snap + " 1"));
    CHECK_EQ(c.last_applied(), LogIndex{0});  // a failed restore changes nothing
}

// ---------- whole clusters ----------

namespace {

using namespace quorum::kv;

constexpr Tick kBound = 20000;

KvClusterConfig snapshot_config(std::shared_ptr<StorageProvider> storage = nullptr) {
    KvClusterConfig cfg;
    cfg.servers = 3;
    cfg.clients = 1;
    cfg.raft.snapshot_threshold = 10;
    cfg.storage = std::move(storage);
    return cfg;
}

NodeId leader_of(KvCluster& k) {
    k.raft().run_until([](const RaftCluster& c) { return c.stable_leader().has_value(); }, kBound);
    return *k.raft().stable_leader();
}

bool all_caught_up(const KvCluster& k) {
    const auto l = k.raft().stable_leader();
    if (!l) return false;
    const RaftNode& leader = *k.raft().node(*l);
    for (NodeId id : k.raft().ids()) {
        const KvService* s = k.service(id);
        if (!s || s->state().last_applied() != leader.commit_index()) return false;
        if (s->state().data() != k.service(*l)->state().data()) return false;
    }
    return leader.commit_index() == leader.last_log_index();
}

}  // namespace

TEST(snapshot_cluster_catches_a_restarted_follower_up_with_install_snapshot) {
    for (std::uint64_t seed = 1; seed <= 20; ++seed) {
        KvCluster k(seed, snapshot_config());
        ElectionSafetyChecker election;
        LogSafetyChecker logs;
        k.raft().add_observer([&](const RaftCluster& c) {
            election.check(c);
            logs.check(c);
        });
        const NodeId l = leader_of(k);
        const NodeId down = l % 3 + 1;
        k.raft().crash(down);
        for (int i = 0; i < 40; ++i)
            CHECK(k.execute(0, Op::Put, "k" + std::to_string(i % 5), "v" + std::to_string(i)));
        k.run_for(5);
        const RaftNode& leader = *k.raft().node(*k.raft().stable_leader());
        CHECK(leader.snapshot_index() >= 30);  // compacted while `down` was away
        CHECK(leader.log().size() < 20);       // the log stays short

        k.raft().restart(down);
        CHECK(k.run_until([](const KvCluster& c) { return all_caught_up(c); }, kBound));
        const RaftNode& back = *k.raft().node(down);
        CHECK(back.snapshots_installed() >= 1);
        CHECK(back.snapshot_index() > 0);
        CHECK(election.ok());
        CHECK(logs.ok());
    }
}

TEST(snapshot_cluster_on_disk_restarts_from_snapshots) {
    for (std::uint64_t seed = 1; seed <= 20; ++seed) {
        auto disks = std::make_shared<quorum::testing::SimDisks>(seed);
        KvCluster k(seed, snapshot_config(disks));
        LogSafetyChecker logs;
        k.raft().add_observer([&](const RaftCluster& c) { logs.check(c); });
        leader_of(k);
        for (int i = 0; i < 35; ++i) CHECK(k.execute(0, Op::Put, "k" + std::to_string(i % 4), std::to_string(i)));
        k.run_for(5);
        const auto before = k.service(*k.raft().stable_leader())->state().data();
        for (NodeId id : k.raft().ids()) k.raft().crash(id);
        for (NodeId id : k.raft().ids()) k.raft().restart(id);
        for (NodeId id : k.raft().ids()) {
            CHECK(k.raft().node(id)->snapshot_index() >= 20);
            CHECK(k.service(id)->state().data().size() == before.size());  // restored, not replayed from 1
        }
        CHECK(k.run_until([](const KvCluster& c) { return all_caught_up(c); }, kBound));
        CHECK(k.service(*k.raft().stable_leader())->state().data() == before);
        CHECK(logs.ok());
    }
}
