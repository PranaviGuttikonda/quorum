# quorum

A Raft-based replicated key-value store in C++20, tested with deterministic simulation.

> **Status:** a replicated key-value store (put, get, delete, cas) with exactly-once client
> requests, on Raft (§5.2–5.4, §7, §8), on a deterministic simulated network. Every fuzzed
> client history is checked for linearizability. Raft state is kept in checksummed files and
> recovered after crashes, and is tested on a simulated disk that loses or tears unsynced
> writes. Nodes snapshot their state and compact the log, and a follower that falls behind
> the leader's snapshot catches up with InstallSnapshot. A browser visualizer runs the same
> engine in WebAssembly. Next on the roadmap: benchmarks.

**Try it:** [pranaviguttikonda.github.io/quorum](https://pranaviguttikonda.github.io/quorum/) runs the real
engine in your browser, compiled to WebAssembly. Crash servers, split the network and send
commands while you watch elections, replication and commits happen. Drag the timeline back
to any earlier moment, or press Chaos for a minute of random failures under load, followed
by a linearizability check of everything the clients saw.

![The visualizer during a network split](docs/screenshots/desktop-5-split.png)

## Why deterministic simulation

Bugs in distributed systems usually show up only under rare orderings of delays, message
losses, partitions and crashes. In quorum, every source of nondeterminism (time,
randomness, the network) goes through a single seeded simulator. A failing run can then be
replayed exactly from its seed, and thousands of adversarial schedules can run in seconds.

## Building and testing

Requirements: CMake ≥ 3.20 and a C++20 compiler (GCC or Clang).

```sh
cmake -S . -B build
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

To run only some tests, pass a substring of their names:

```sh
./build/tests/quorum_tests network_partition
./build/tests/quorum_tests replication_fuzz
./build/tests/quorum_tests kv_
```

The fuzz tests run 1,000 seeds each with random crashes, partitions, 10% message loss and
10% duplicate delivery while clients keep writing. Invariant checkers run after every tick:
Election Safety, Log Matching, State Machine Safety and Leader Completeness. The KV fuzz
also checks every client history for linearizability, with a Wing & Gong/Porcupine-style
checker that explains any failure. It checks that every replica ends up with the same map,
and that every write executed exactly once. Every fuzz suite also runs with nodes on
file-backed storage over a simulated disk, where each crash is a power loss that drops or
tears unsynced writes, and some crashes land in the middle of a disk call. Two more KV suites
turn snapshots on every 20 entries, so logs are compacted constantly and restarted or
partitioned nodes catch up through InstallSnapshot, in memory and on the simulated disk. A
failure prints its seed, and the same seed replays the same run exactly.

Each fuzz test runs `QUORUM_FUZZ_SEEDS` seeds (default 1000), for example
`QUORUM_FUZZ_SEEDS=200 ./build/tests/quorum_tests`. CI uses 200 in Debug and 1000 in Release.

The code builds with `-Wall -Wextra -Werror`. CI runs on Ubuntu and macOS in Debug and
Release.

## Snapshots and log compaction

With `RaftConfig::snapshot_threshold` set, a node snapshots its state machine once that many
applied entries sit above its last snapshot, and drops them from the log (§7). It is off by
default, and the visualizer leaves it off so every entry stays visible.

- A snapshot is taken at one tick and compacted to at the next, like a snapshot written in
  the background. That also means every entry was visible to the invariant checkers before
  it disappeared.
- When a follower needs entries the leader has compacted, the leader sends InstallSnapshot.
  The follower keeps its log after the snapshot only if it holds the snapshot's last entry
  with the same term (Figure 13). Snapshots travel in one message, since the simulated
  network has no size limit.
- On disk, the snapshot gets its own file, replaced atomically. The log is then rewritten
  without the entries it covers. If power fails between the two, recovery notices and
  finishes the rewrite. A test crashes `save_snapshot` at every disk call and checks that
  recovery always gives the old state or the new one.
- The KV snapshot holds the map and the client sessions, so a request retried across a
  snapshot still runs exactly once.

## Visualizer

The page in `web/` is plain HTML, CSS and JavaScript. It draws what the engine reports and
nothing else. It has a dark "control room" theme, and a cool light one when the system asks
for light. Every colour is a CSS variable, including the ones the canvases use, and text
meets WCAG AA in both schemes. The fonts are IBM Plex Sans and IBM Plex Mono (self-hosted
Latin-1 subsets, 78 KB in all). `web::Simulation` (`include/quorum/web/simulation.h`) hosts a 5-server
`KvCluster` with memory storage. It is exposed to the page through embind and returns
JSON snapshots. Building the page needs Emscripten:

```sh
emcmake cmake -S . -B build-web -DCMAKE_BUILD_TYPE=Release
cmake --build build-web --target quorum_web    # writes build-web/site
python3 -m http.server -d build-web/site 8000  # then open http://localhost:8000
```

A run's seed and every action you take are kept in the URL, so "Copy link" replays the run
exactly. The same recording drives the timeline: scrubbing back rebuilds the engine from the
seed and replays the actions up to that tick, and a new action from there starts a new
branch. The load generator and chaos mode run inside the engine on seeded streams, so they
replay too. When chaos ends, the page runs the same linearizability checker as the fuzz tests
on the whole client history. CI checks that the WebAssembly build prints the same scenario trace as the native
build, then uses the page in headless Chrome (`scripts/web_smoke.mjs`). Pushes to `main`
deploy it to GitHub Pages.

## Layout

```
include/quorum/sim/     deterministic RNG, tick clock, simulated network, simulated disk
include/quorum/storage/ file interface, POSIX files, CRC32
include/quorum/codec/   strict text codec shared by every wire format
include/quorum/raft/    Raft node, messages, storage (memory, files), services, test cluster, invariant checkers
include/quorum/kv/      KV state machine, server, simulated client, history, KV cluster
include/quorum/web/     host for the browser visualizer (JSON snapshots)
web/                    the visualizer page and its embind bindings
scripts/                WASM determinism check and headless-browser smoke test
src/                    implementation
tests/                  test harness and tests
docs/                   design notes
```

## Roadmap

See [docs/VISION.md](docs/VISION.md).
