# SlateDB-in-Flink --- Investigation Journal

The questions and answers behind this PoC and `README.md`, in the order they happened.
Rebuilt from the transcript, close but not word for word. Where running the code corrected an answer, it says so.

Method: check the source, don't go from memory. Everything here was checked against SlateDB 0.14.1, its UniFFI Java binding
(with `javap`), the Flink 1.20/2.3 docs, and the tests. A ⚡ marks something only running the code showed.

Later evidence: a keyed-state module built from this PoC (SlateDB 0.17.0, run in a shadow deployment of a stateful
streaming job) found four bugs and two config incidents that this PoC did not. Phase 16 and README S16.26 list them.

---

## Phase 0 --- Warmup: SlateDB vs RocksDB

**Q: "what do you think of slatedb versus rocksdb"**
RocksDB reads local disk in microseconds. SlateDB reads object storage in milliseconds. RocksDB is mature and
fastest. SlateDB scales up and down, costs little for big state, is pre-1.0, and wants batched writes and a warm
read cache. Also pointed at ForSt as the option Flink already ships for this.

---

## Phase 1 --- How Flink state works, and the SlateDB idea

**Q: "how does flink track key range of a rocksdb instance"**
By key groups, not by arbitrary ranges. `keyGroup = murmurHash(key.hashCode()) % maxParallelism`. One RocksDB is
one subtask holding one unbroken `KeyGroupRange`. The key group goes in the byte prefix on disk, so a range of key
groups is a range of bytes. To rescale: find the handles that overlap, clip them with `deleteRange`, merge.

**Q: "does flink expose KeyGroupRange to processfunction"**
Not directly. You can work it out with `KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(maxP, p, idx)`.
That's runtime-internal and could change. (Later ✅ in both PoC modules.)

**Q: "if i use slatedb in a flink processfunction, can i do similar rescaling"**
Not on its own, because SlateDB sits outside the keyed-state backend. By hand it's doable, and might even be
cheaper, since the data in object storage can be picked up from any node. Two things to watch: fencing out a second
writer, and the exactly-once trap where S3 writes become durable whether or not Flink checkpointed.

**Q: "i don't like forst, its a bad design."**
Fair enough: the async API is a burden, an LSM on object storage fits poorly, the local cache leaks, and a C++ fork
has to be maintained. The other side: ForSt is already wired into checkpoints, rescale and timers, which is exactly
the work the SlateDB route has to redo.

**Q: "how the design would look like if i do this One DB per subtask (RocksDB-style)"**
Key-group prefix on every key, a `CheckpointedFunction` holding union list state, and a rescale merge loop that
clones, scan-copies, and clips by hand. Left open: what clone-from-checkpoint actually does, and whether range
delete exists.

---

## Phase 2 --- Verifying the SlateDB API against source

**Q: "yes" (verify clone + range delete)**
✅ `create_checkpoint` and `create_clone` exist; the clone is shallow and shares SSTs. ❌ **No range delete**, so
clipping has to be done key by key. Bonus finds: a `merge` operator and transactions.

**Q: "yes" (shipped crate vs RFC)**
**0.14.1** (2026-07-01). Checkpoint ✅. Clone ✅, but through a **builder** (`CloneBuilder`) rather than a plain
function, so the earlier sketch was wrong. Range delete ❌. `merge`, `begin` and `scan` are all there.

**Q: "slatedb api is async, how do i integrate with flink?"**
The official **Java binding** (`io.slatedb:slatedb-uniffi`) hands you `CompletableFuture`. Block inside a
`KeyedProcessFunction` and read-modify-write stays safe; use `RichAsyncFunction` and it isn't. Going the mailbox
route means rebuilding ForSt.

**Q: "yes" (CloneBuilder + CloneSourceSpec)**
`CloneSourceSpec { path, checkpoint: Option<Uuid>, projection_range }`. `build()` is async and ends the chain.

**Q: "yes and yes" (binding Java signatures)**
Corrections: checkpoints live on **`Admin.createDetachedCheckpoint`**, not on `Db`. `close` is called
**`shutdown`**. `put` and `merge` return a `WriteHandle`. The builders **don't chain**; the setters return void.
`AdminBuilder.build()` is **synchronous**.

**Q: "yes" (AdminBuilder)**
`AdminBuilder(path, store).build()` sync. Void setters, not fluent.

---

## Phase 3 --- Compaction, backpressure, memory, disk

**Q: "how do i run compaction for slatedb within flink?"**
The compactor is **on by default and runs inside the TaskManager JVM**. Two other choices: a standalone sidecar
(`run-compactor`), or the distributed one, which I thought was RFC-only until Phase 14 found it shipped. Turn the
embedded one off with `compactor_options.worker = null`. Only one writer, always.

**Q: "does compaction block writes?"**
No. It reads SSTs that never change and coordinates through **CAS plus epoch fencing**. But writes do stall on
**L0 backpressure** once compaction falls behind.

**Q: "yes" (L0 threshold + defaults)**
`l0_max_ssts_per_key` is what causes write stalls (default **8**). `l0_max_ssts` is just manifest bookkeeping.
`poll_interval=5s`, `max_unflushed_bytes=1GiB`, `l0_sst_size_bytes=64MiB`. That `8 x 5s` is why stalls come in bursts.

**Q: "how does slatedb use java memory? which flink memory section?"**
**All of it is native, outside the heap** (FFM). **Flink has no section for it**, so the container gets
OOM-killed with nothing to show for it (`exit 137`).

**Q: "yes" (block cache + builder wiring)**
`DEFAULT_BLOCK_CACHE_CAPACITY=512MiB` plus `128MiB` for metadata is **640MiB per DB**. Behind the `foyer`/`moka`
features.

**Q: "does slatedb spill to disk? can i limit memory?"**
**It never spills.** Under pressure it evicts cache and pushes back on writes. The limits are **soft**, because
eviction runs asynchronously and overshoots. About **1.66 GiB per DB** at defaults, though Phase 14 measured the
real peak nearer 2.1 GiB, because `max_unflushed_bytes` doesn't count the active memtable or the L0 encodes in
flight. The moka cache only counts approximately.

---

## Phase 4 --- The design doc, then hybrid tiering

**Q: "gather all infos in a design doc"**
Wrote `slatedb-flink-integration-design.md` (S0-S12), later folded into `README.md`.

**Q: "combination of rocksdb + slatedb ... 1 day hot, older cold"**
Pattern 1, write through to SlateDB and let it be the source of truth, is easy. Pattern 2, really moving state
down a tier, is harder. To keep it correct: write cold before you clear hot, let hot win on reads, and keep the
SlateDB checkpoint id in Flink state.

**Q: "explain the async/mailbox path"**
✅ `onTimer` and `processElement` never run at once. ✅ TTL gives you **no** callback when something expires, so
timers are the only handle. ✅ Checkpoints are taken between records, never mid-record. Building the
`MailboxExecutor` path means rebuilding ForSt.

**Q: "yes"** --- added S13 (hybrid tiering).

---

## Phase 5 --- Version matrix, resharding, gap analysis

**Q: "i use flink 1.20" + "verify 2.3 too"**
**1.20**: no ForSt, no async state, and the deprecated RuntimeContext getters still there. **2.3**: ForSt,
`enableAsyncState()`, `state.v2`, and those getters **gone**. Neither one puts `getMailboxExecutor()` on
RuntimeContext, which corrects an earlier answer. Added the S0.1 decision guide.

**Q: "yes" (JAR cache features)**
`features=["all"]` pulls in `foyer` and `moka`, so the JAR ships with the cache **on**. Budget ~1.66 GiB per DB,
peaking near 2.1 GiB per Phase 14.

**Q: "does spinning up many slatedb instances hurt?"**
You get N/P instances per subtask and the costs multiply. ✅ The Tokio runtime is one per process, so no thread
explosion. ✅ `DbCache` can be shared. ❌ `max_unflushed_bytes` and the compactors are per instance. **Corrected
the earlier claim that the DB count stays small and fixed.**

**Q: "yes" (cache namespacing)**
`CachedKey { scope_id, sst_id, block_id }`, so a shared cache **can't mix entries up**. (Later ✅ at P=4.)

**Q: "how to reshard if bucket size changes?"**
Changing the bucket size is a state migration. **Keep the logical shard separate from the physical DB**: with many
small shards, resharding is just a new map. There's no built-in split or merge; clone-with-projection is the split
tool. `maxParallelism` is fixed forever.

**Q: "what's missing to replace rocksdb statebackend?"**
The blocker is that Flink's state API is synchronous and SlateDB's is not. Engine gaps: **no range delete**, and
the **compaction filter** ❌ isn't in the Java binding. Most of "what's missing" is rewriting ForSt with SlateDB
underneath.

**Q: "verify all API needed is in java"**
Every type we need is there. Corrections: `CheckpointCreateResult.id()` returns a **String**,
`DbReader.withCheckpointId` gives us the read path for rescale, and `CheckpointScope` isn't bound, which doesn't
matter.

---

## Phase 6 --- Correctness deep-dive (the showstoppers)

**Q: "any major risk you're not confident about?"**
The things that could sink it: exactly-once restore was **never tested**, there's a window where fencing might not
hold during failover, and the on-disk format is pre-1.0. Plus the unknowns you only learn in production: tail
latency, the S3 bill, and nobody having run this before.

**Q: "yes" (exactly-once restore + fencing)**
✅ A **reader** pinned to a checkpoint leaves out the WAL written after it. ❌ But reopening as a **writer brings
that WAL back to life** (`fence.rs`). So there is a fencing window.

**Q: "yes" (WAL-replay code)**
`db_reader.rs`: a checkpoint-pinned reader stops replay where the manifest says to. `fence.rs`: a writer reopening
scans the WAL and brings it back. So restore has to go through **clone-from-checkpoint**, never a writer reopen.

**Q: "yes" (clone.rs WAL handling)**
✅ **ANSWERED, and it's safe.** `clone.rs` only copies WAL in `[replay_after_wal_id+1, next_wal_sst_id)`, taken
from the checkpoint state, so nothing written after the checkpoint comes across. Exactly-once through
clone-on-restore holds up.

**Q: "yes"** --- wrote `CloneRestoreExactlyOnceTest.java`, later `slatedb-verify`.

---

## Phase 7 --- Building & running the PoC

**Q: "create flink-slatedb-poc ... sample apps ... docker compose"**
✅ `io.slatedb:slatedb-uniffi` is on Maven Central. ⚡ The **JAR needs Java 22 for FFM (class version 66)**, which
clashes with the JVMs Flink runs on. Looked inside: fat JAR with native libs for every platform. A plain Maven
dependency works.

**Q: "spin up 2 flink projects, ignore docker"**
Built `flink-1.20-poc` (JDK 11) and `flink-2.3-poc` (JDK 17). ✅ Both compile. But `javac` on 11 or 17 **can't
read** Java 22 classes, so the SlateDB code moved into a `slatedb-verify` module on JDK 22+. Installed Temurin 25.

**Q: "impossible to run slatedb with flink?"**
⚡ **No.** **Flink 1.20 and 2.3 both run on JDK 25** with `--add-opens`. You can work around it, though Flink
doesn't support that JVM. Dropped the "showstopper" framing.

---

## Phase 8 --- End-to-end and higher-fidelity tests

**Q: "do it" (end-to-end)**
Built `FlinkSlateDbE2E`: a real Flink operator with SlateDB behind it, restoring from a clone, exactly once. ⚡ Found
a **bug that loses data quietly: `flush()` does not commit the manifest.** `Db.flush()` only touches the WAL; you
need a **memtable** flush through `flushWithOptions(MEM_TABLE)`. ⚡ Also, `ObjectStore.resolve` wants an empty path,
with the db name going to the builder.

**Q: "anything not verified?"**
Only about 20-25% of it. The main claim, SlateDB running inside a live Flink job, hadn't been tried end to end.

**Q: "test rescale"**
`SlateDbRescaleE2E`: ✅ 3-to-2 down and 2-to-4 up, every invariant held. ⚡ **Projection really clips the data**,
which is better than assumed.

**Q: "yes" (recovery)**
`FlinkSlateDbRecoveryE2E`: real `enableCheckpointing`, a failure thrown in on purpose, then recovery. ✅ Every key
counted exactly 10, so exactly-once. ⚡ The source offset has to be checkpointed in step with the SlateDB
checkpoint id.

**Q: "yes" (hybrid)**
`FlinkHybridTieringE2E`: RocksDB hot, SlateDB cold. ✅ Demote, promote, hot wins, counts exact (demotions=5,
promotions=2). ⚡ Java records break Kryo on JDK 25, so use POJOs.

---

## Phase 9 --- Being pushed to test what actually matters

**Q: "any major risk?"**
Correctness looks solid. What's left: a JVM Flink doesn't support, a pre-1.0 format, nobody having done this
before, and **everything operational**. My tests are gentle.

**Q: "tested parallelism > 1?"**
**No.** Every SlateDB test ran at P=1. The Flink-only tests used P=2 or 3, with no SlateDB in them.

**Q: "test shard-per-bucket? compaction?"**
- `SlateDbCompactionE2E`: ✅ L0 climbed then drained, **2000 keys intact**. ⚡ `Settings.set` takes JSON values.
- `FlinkShardPerBucketParallelE2E`: ✅ **P=4, 16 shards, 16 DBs open at once**, one shared cache, 800 keys each
  counted exactly 3. First embedded test above P=1, and S12.7's cache safety shown **live**.

**Q: "why did you miss those? test everything else."**
I'd been treating the **first green check as the finish line**. Wrote a coverage audit. Still untested because it
needs real infrastructure: S8 backpressure, the S9/S9A memory OOM, S14 reshard, a real savepoint rescale, and all
the S11 operational risks.

**Q: "move design doc into readme"** --- done. **"collect prompts in markdown"** --- this file.

---


## Phase 10 --- Orphan cleanup, serialization, read-your-writes, serde, compaction control, merge/split

**Q: "does slatedb clean up orphan files after compaction?"**
What the source says: a background GC (every 60s, `min_age` 300s) deletes orphaned SSTs.

⚡ **Wrong.** With `min_age=1s`, GC deleted **nothing**. Killed four theories with DEBUG logs before finding it:
**every manifest commit makes the compactor write a checkpoint that expires in 900s, hardcoded**
(`compactor_state_protocols.rs:250`), and that pins the SSTs just compacted. Orphans stick around **~15 minutes no
matter what `min_age` says.** Over a 17-minute run: files went **15 to 7 at t+900s to 4 at t+930s**. So the answer
is **yes, but ~15 minutes late, and you can't change that from Java.** Added `SlateDbGcE2E` and `SlateDbGcLongE2E`,
plus README S16.13/S9A.

Also from the source: **bloom filters** are on by default at 10 bits per key. **Foyer and moka** are both in-memory
block caches; foyer is the default and has a disk version, moka is memory only. **At ~1000 DBs** you'd need ~1.1
GiB of native memory each, which is an OOM. Cut it down with a shared cache and fewer physical DBs.

**Q: "serialization overhead?" -> "benchmark it"**
⚡ `SlateDbMarshalBench` on `memory:///`, so every read hits the cache. **Serialization is cheap**, about 4 us/op
of memcpy from 16 B up to 16 KB. **The round trip is what costs**: ~44 us serial, but 256 in flight gets you
~97k/s. The ~1 ms per PUT batch is `await_durable` waiting on the WAL flush. All of it disappears next to S3, which
is 100-200x more. So: pipeline, use `WriteBatch`, and don't await one call at a time. S16.14.

**Q: "read-your-writes before flush?"**
✅ `ReadYourWritesE2E`: 8 checks pass (put-then-get, overwrite, delete, read-modify-write 500 times, 2000 keys,
scan, `durable=false`). **Inside one instance you always read your own writes, flush or no flush.** The memtable is
what gives you that; flushing is about surviving a crash. S16.15.

**Q: "serialize java objects like flink does in rocksdb?"**
✅ `FlinkSerdeSlateDbE2E`: Flink's `TypeSerializer` with `DataOutputSerializer`/`DataInputDeserializer`, the same
way `RocksDBValueState` does it. 1000 POJOs round-tripped intact. ⚡ Collection fields have to be mutable
(`ArrayList`), and use POJOs rather than records. The block cache holds bytes, not objects, so lean on it by
default and only add an on-heap object cache if a profiler says deserialization is the problem. Schema evolution is
the one RocksDB feature you'd have to rebuild. S6.1a/S16.16.

**Q: "trigger compaction from downstream? pause/resume writer?"**
The premise doesn't hold. Compaction never blocks (CAS plus epochs, no lock). The Java binding is read-only
(`CompactorStateView`), so you can't trigger anything. And Flink has no back edge to send a signal through. ⚡ **I
gave up on writing my own non-blocking test**: on a laptop the ~9s pauses from L0 backpressure can't be separated
from compaction itself. Cited SlateDB's own `test_compactor_compacts_l0` (`compactor.rs:1602`) instead. S7.3.

**Q: "RFC-0004 projection/union for merge/split?"**
`SlateDbMergeSplitE2E`: 600 keys, split with projection, unioned back. ✅ All 5 checks pass. The RFC's rules: a
union needs ranges that don't overlap and sit next to each other, with the WAL flushed to L0 first. This is the
clean way to do the S6.4 rescale. S16.17.

---

## Phase 11 --- Systematic RFC gap sweep (all 28 RFCs)

**Q: "look through each rfc for gaps"**
Six readers in parallel over 28 RFCs, then checked again against the v0.14.1 source and JAR. What turned up:
- **Conditional writes are required** (RFC 0001, VERIFIED): manifest CAS, fencing and exactly-once all need a
  conditional PUT, which S3 only got in Aug 2024. Never said out loud, never tested. **The big one.**
- Detached-checkpoint lifetime (0004/0005): let it expire and Flink can't restore; give it no expiry and it piles
  up; no `Db::destroy`; and an invalidated iterator can cut a rescale scan-copy short.
- The big-endian key-group prefix (0016 was rejected, so bytes sort lexicographically forever): never stated, and
  projection breaks without it.
- Segment-oriented compaction (0024, VERIFIED bound): a third layout option S4 left out.
- No plan for observability (0021, VERIFIED that `DefaultMetricsRecorder` is bound).
- Corrections: TTL cleanup DOES work from Java (VERIFIED), so S15.3 was wrong. `await_durable=true` is NOT required
  for exactly-once, so S7.3 overstated it. Also `withWalObjectStore`, `CloseReason.Fenced`, CDC/`WalReader` all
  shipped, and TTL runs on wall-clock time only.
Folded into **README S17**, with fixes to S7.3 and S15.3.

**Q: "verify from actual test?"**
- ✅ **Fencing (S17.9):** the second writer fences the first, which throws `Error.Closed{reason=FENCED}`. The signal
  is real.
- ⚡ **TTL (S17.6): WRONG.** The sweep was wrong and so was my first fix. A `get` after the TTL still returns the
  value; it only goes away on a compaction merge. So TTL **frees space eventually and never filters reads**. A Flink
  cold tier has to check expiry itself. Second time the tests caught me. Rewrote S17.6 and S15.3.

**Q: "test full savepoint-rescale fused with projection/union?"**
`FlinkRescaleSavepointE2E`, the flagship test. A real MiniCluster going **P=2 -> P=4 -> P=1** through savepoints.
Union list state gets redistributed and each subtask unions the old shards it overlaps, with projection. Every key
counted **exactly 9**. That takes S6.4 from a guess to a **measured result**. Scope: one JVM, `file:///`. S16.18.

---

## Phase 12 --- JDK-25 sweep + Flink-2.3-supports-25 fact-check

**Q: "flink 2.3 supports java 25?"**
**No.** 2.3.0 lists only Java 17 (default) and 21 (experimental). S0/S16.3 saying "it runs but isn't supported" was
right.

**Q: "try java 25 for all tests"**
**Everything passes** on Temurin 25.0.3: `flink-1.20-poc` ✅, `flink-2.3-poc` ✅, `slatedb-verify` ✅, and 13 e2e
mains ✅. Needed `--add-opens`. JDK 25 is the target now. JDK 21 still can't load the binding at all (S16.3).

**Q: "cache eviction? metrics?"**
Eviction works on **blocks**, not records (moka uses W-TinyLFU, foyer uses S3-FIFO). `SlateDbMetricsE2E` wires up
`DefaultMetricsRecorder`, and the default recorder does nothing at all. ⚡ **The real list is 43 names and 125
series**, and several names in the RFC were wrong, like `object_store.request_duration_seconds` rather than
`db.request_duration_seconds`. Wrote **S18, Observability**. Two things that wouldn't compile: `snapshot()` returns
an immutable list, and `MetricValue` gives you `.v1()`, not `.value()`.

---

## Phase 13 --- Cache sharing, disk cache, checkpoint-vs-savepoint reshard

**Q: "share foyer cache between instances?"**
`SlateDbSharedFoyerCacheE2E` (S16.20): one cache, 4 DBs, **same keys but different values**, and each DB read its
own (`crossContaminated=0`). The `scope_id` keeps them apart.

**Q: "foyer disk directory? CachedObjectStore vs foyer?"**
The binding gives you **only the memory-only `FoyerCache`**. The disk version, `FoyerHybridCache`, is **not bound**,
so Java can't reach it. The local cache you can reach is the **object-store cache** (`CachedObjectStore`), which is
a different layer, set up through `root_folder`. `SlateDbDiskCacheE2E` (S16.21): **768 cache files** and every read
correct. **Fixed S9.1a.**

**Q: "reshard from checkpoint or strictly savepoint?"**
`FlinkRescaleCheckpointE2E` (S16.19): P2-P4-P1 with **no savepoint anywhere**, exactly-once, every key 9. So
rescaling does **not** need a savepoint; a retained checkpoint is enough. ⚡ Harness trap: no logging plus infinite
restarts gives you a failure loop you never see. Fixed with `noRestart()` and `requestJobResult`.

**Q: "how are writes cached for read?"**
I answered "read-through, not write-through", which was **wrong, and Phase 14 fixed it.** Fresh writes come out of
the memtable, and the WAL and compaction output do skip the cache, but the L0 flush puts its blocks and index
straight in. S9.1c.

**Q: "compression? codec change break files?"**
`SlateDbCompressionE2E` (S16.22): off by default, with all four codecs compiled in. Zstd took 468,933 bytes down to
45,780, a factor of 10.24. Each SST footer records its own codec, so switching is safe, shown with a DB holding
both. The enum is PascalCase: `"Zstd"`, not `"zstd"`. A standalone compactor should use the writer's codec.

---

## Phase 14 --- Config tuning: poll intervals, sidecar compaction, the recommendation matrix

All of this came from reading 0.14.1. None of it was run, and S8.1 says so in its first line. One number has been
measured since: the idle request rate, 8.0 req/s against the 7.9 worked out below (Phase 15, S16.23).

**Q: "good default for `manifest_poll_interval` in Flink?"**
Keep the 1s default. It's the writer's only way out of an L0 stall, and `Db::refresh_manifest()` isn't in the Java
binding, so there's no manual way out. Each poll costs 3 object-store requests.

**Q: "`compactor_options.poll_interval` and `commit_compacted_interval`?"**
Four separate tickers, not one loop. Coordinator: `poll_interval` 5s for `PollManifest`, a hardcoded 10s for
`LogStats`, and `commit_compacted_interval` 1s for `CommitCompacted` (`compactor.rs:531-544`). Worker:
`compactions_poll_interval` 5s, **jittered `[0.5x, 1.5x]`** (`compaction_worker.rs:856`, with the spread set at
`dispatcher.rs:158`). Add them up and the scheduling delay L is about 12.5s at stock settings, which is what the L0
headroom has to cover.

**Q: "how can i run compactor out of taskmanager?"**
Two levels. `compactor_options.worker = null` keeps the coordinator (`db/builder.rs:689`), and
`compactor_options = null` gets rid of both (`db/builder.rs:633`). ⚠️ Leaving `worker` out does not turn it off:
`#[serde(default = "default_compaction_worker_options")]` returns `Some(...)` on purpose (`config.rs:1279-1287`).
Neither the compactor nor GC is exposed to the JVM, so the only sidecar you can run is the Rust CLI. GC also
defaults to `Some`.

⚡ **The worker inside `slatedb run-compactor` writes SSTs with NO compression.** `CompactorBuilder::build` uses
`..SsTableFormat::default()` and the builder has no compression field at all (`db/builder.rs:1216-1220`), so that
worker runs with `compression_codec: None` and `min_filter_keys: 0` while this backend writes Zstd. Reads still work,
because the footers say what they used (S16.22), but the compacted levels come out about 10x bigger.
`CompactionWorkerBuilder::build` does honor both (`db/builder.rs:1436`), and `run-worker` is the only CLI path that
reads `Settings::load()` (`main.rs:404-425`), while `run-compactor` hardcodes the defaults (`main.rs:73`). So
`--no-embedded-worker` plus a separate `run-worker` isn't a style choice, it's required. Nested worker options need a
`SlateDb.json`, because the figment `Env` provider has no `.split()` and `SLATEDB_` vars only reach top-level keys
(`config.rs:951-960`).

⚡ **A second coordinator kills the first DB handle.** `init_compactor` bumps `compactor_epoch`
(`manifest/store.rs:52`), so the loser's next refresh comes back `Fenced`. That error ends `MessageDispatcher::run`
(`dispatcher.rs:305`), `TaskMonitor::run` writes it into the shared `DbStatusManager` and cancels every token
(`dispatcher.rs:577-615`), and then `check_closed()` fails every get and put from 11 places in `db.rs`. One fenced
background task takes the whole subtask with it. So the order is: disable, redeploy, then start the sidecars.

⚡ **Distributed compaction SHIPPED; it isn't a roadmap item.** S7.1 and S12.6 both said RFC-only, and both were
wrong: statuses at `compactor_state.rs:246`, the worker's CAS claim at `compaction_worker.rs:331`, heartbeat reclaim
at `compactor.rs:734`, CLI at `args.rs:205,218`. Many workers per DB is supported. Many coordinators is not.

**Q: "recommendation matrix for configs and shard size across 1/10/100 MB/s x 1s/10s/1min/10min latency"**
Wrote **S8.1**. Two findings shaped the matrix rather than the other way round:

⚡ **`l0_sst_size_bytes` caps SST size and never sets a minimum.** The checkpoint barrier calls
`flushWithOptions(MEM_TABLE)`, which freezes the memtable unless it's byte-for-byte empty
(`batch_write.rs:364-375`). So every barrier writes one L0 SST per DB whatever its size, and the L0 rate is
`r/l0_sst_size_bytes + 1/checkpoint_interval`. A 1s checkpoint interval means about 1 L0 SST per second per DB at
*any* throughput. Also, the freeze check uses `estimate_encoded_size_compacted`, which says outright that it doesn't
model compression (`format/sst.rs:1020`), so with Zstd on, the real objects come out much smaller than the trigger
size.

⚡ **You have 4 SSTs of headroom before a stall, not 8.** `clamp_min` returns `None` below
`min_compaction_sources`=4 (`size_tiered_compaction.rs:372`), and `can_dispatch` stalls at `l0_max_ssts` and
`l0_max_ssts_per_key`=8 (`tracker.rs:288,292`). That gap has to soak up `p x L`. So
`l0_max_ssts >= min_compaction_sources + p x L`, which every profile's numbers satisfy.

⚡ **S9.4's "cut `max_unflushed_bytes` to 64-128 MiB" was bad advice.** The flush pipeline wants
`l0_flush_parallelism` (4) x `l0_sst_size_bytes` (64 MiB) = 256 MiB in flight. A 128 MiB cap trips the
`db.rs:330-400` backpressure loop (30s wait timeout, `db.rs:355`) before four flushes can be outstanding, so you
save memory and buy a stall. Corrected to **384 MiB** in S4.1, S8, S9.4 and S10.

⚡ **`max_sst_size` defaults to 256 MiB, not 1 GiB.** S5D took the number from an example in a doc comment
(`config.rs:64`), but `Default` says `256 * 1024 * 1024` (`config.rs:1268`). Fixed.

⚠️ **`scheduler_options` values have to be JSON strings.** It's a `HashMap<String,String>` parsed with
`value.parse::<usize>()` (`config.rs:1111,1318`), sitting right next to numeric siblings. A bad value logs a warning
and quietly keeps the default (`config.rs:1320`). No build failure, no sign anything is wrong.

**Request cost, finally worked out.** Every read of the manifest or `.compactions` is a LIST, a GET, and a
conditional GET: list the directory, get the newest file (`slatedb-txn-obj/src/object_store.rs:347`), then read the
`gc/<name>.boundary` object with `If-None-Match` (`:160-171`, `:694`). About 7.9 requests a second for an *idle* DB
at stock intervals, ~12.7 with 1s polls. LIST dominates at 12.5x the price of a GET: roughly $40/month per DB, ~$640
at N=16. That's list price on paper,
not a bill. It turns S11's "S3 request cost unmodeled" risk into a number good to within 10x.

**The cell not to build:** 100 MB/s at a 1s checkpoint interval. That's 16 forced flushes and 16 manifest CAS per
second, each one rewriting a multi-MB manifest, on top of ~700 MB/s of compaction, plus a detached checkpoint per
barrier (`SlateDbResource.java:203`) and the coordinator's 900s pin per manifest write. Use a 10s or longer interval
and get freshness from `await_durable=false` plus a barrier flush (S17.7) instead.

**Q: "can you also add taskmanager memory sizing to the matrix"**
Added a per-cell memory subsection to S8.1. Sizing off `max_unflushed_bytes` alone comes in ~450 MiB/DB short,
because three things sit outside that cap:

⚡ **The cap excludes the active memtable.** `maybe_apply_backpressure` sums `wal_buffer.estimated_bytes()` plus
the `imm_memtable` list, with the comment "Exclude active memtable to avoid a write lock" (`db.rs:322-342`,
comment at `:326-327`). Peak resident memory is the cap plus one `l0_sst_size_bytes`.

⚡ **Every in-flight L0 flush holds its memtable twice, in two encodings.** `build_imm_ssts` encodes the whole
SST in memory before a byte is uploaded (`flush.rs:30-45`, `sst_builder.rs:358-405`), and each block keeps the
compressed `encoded_bytes` *and* the uncompressed `Arc<Block>` it came from (`format/sst.rs:226-233`, built at
`:286-290`). The uploader keeps that alive on purpose across retries: "Build once, retry only the upload"
(`uploader.rs:179-183`). The frozen memtable stays in `imm_memtable` until the flush lands. With
`l0_flush_parallelism`=4 and 64 MiB SSTs that is ~280 MiB the cap never sees.

⚡ **Embedded compaction can read ahead up to 1 GiB per DB at stock settings.** Each iterator reads ahead
`bytes_to_fetch` x `max_fetch_tasks` = 8 MiB (stated at `config.rs:1214-1220`, wired at
`compactor_executor.rs:340-344`); a sorted-run source holds one SST iterator at a time
(`sorted_run_iterator.rs:78`). So 4 concurrent x 4 subcompactions x 8 sources x 8 MiB = 1024 MiB. A normal single
job over four L0 sources is ~128 MiB. Profile B's `max_compaction_sources`=16 doubles the ceiling to 2 GiB.

Add it up: **~2.1 GiB/DB at peak** against the 1.66 GiB the settings suggest. Fixed S9.1's footprint block, S9.3's
"8 slots = 13 GiB" to 17 GiB, S9.4's recipe, S4.1's per-instance table, and S11's OOM row. Added
`compactor_options.worker.{max_concurrent_compactions,bytes_to_fetch}` to S10.

⚡ **Fix to S9.1c: the L0 flush DOES write through the cache.** The section said the write path never calls
`cache.insert`. `upload_segment_sst` passes `write_cache = true` (`uploader.rs:223`) and `write_sst` under that flag
inserts every block plus the index (`tablestore.rs:393-409`); filters go in on every SST write either way
(`:411-416`, `:443-452`). Checked against the 0.14.1 tag, not just the working tree. WAL SSTs
(`wal_buffer.rs:385`) and compaction output (`tablestore.rs:1183-1185`) pass `false`, and compaction sets
`cache_blocks: false` with the comment "don't clobber the cache" (`compactor_executor.rs:345`) --- which is where
the earlier "read-through only" reading came from. That flips the outcome: a barrier flush *warms* the cache for the
keys just written and pushes out that much of the read working set. A rescale clone is still cold, because the new
`DbCacheWrapper` takes a fresh `scope_id` (`db_cache/mod.rs:611`), so a shared pool holds nothing it can see.

**Q: "does slatedb use flink managed memory?"**
No. `useManagedMemory()` returns `false` (`SlateDbStateBackend.java:298`), and no hook exists that would make
`true` worth anything. RocksDB gets managed memory because it accepts a `WriteBufferManager` and a shared `LRUCache`
built from Flink's own segments. SlateDB's `max_unflushed_bytes` and `DbCache` are sized by its own settings and
allocated by Rust. Flink can't hand it a budget and can't count what it took. The only lever is subtraction
(S9.2, S9.4 step 1).

**Q: "how should we adjust flink memory section to save space for slatedb, should we reduce managed memory
fraction?" / "what is the specific memory section we should increase/adjust?"**
JVM Overhead is the section. Read Flink 2.3.0's derivation code out of the sources jar to pin down why, and
checked 1.20.3 for drift: the logic and every default below match in both.

Overhead is the only component that is plain subtraction --- `deriveProcessSpecWithTotalProcessMemory` takes it off
the top and hands the rest to Flink (`ProcessMemoryUtils.java:109-121`) --- and the only off-heap-ish one that stays
out of `-XX:MaxDirectMemorySize`, since `getJvmDirectMemorySize()` is `frameworkOffHeap + taskOffHeap + network` and
overhead isn't in `FlinkMemory` at all (`TaskExecutorFlinkMemory.java:127-129`). Its defaults are far too small to
hold a SlateDB reserve: `min 192m`, `max 1g`, `fraction 0.10`, with the 1 GiB max kicking in on any pod above
10 GiB. Setting `min` = `max` makes the fraction moot (`capToMinMax`, `:329-336`). Keep `process.size` at the pod
limit so Flink works out `-Xmx` and `MaxDirectMemorySize` from the real cgroup number.

16 GiB pod, 4 slots, 5.0 GiB reserve -> `jvm-overhead.{min,max} = 6g` gives Total Flink 9.75 GiB, network 0.97 GiB,
task heap 8.53 GiB, `-Xmx` 8.65 GiB, `MaxDirectMemorySize` 1.10 GiB. Profile D at 8 slots wants a 32 GiB pod and
`9g`: Total Flink 22.75 GiB, task heap 20.23 GiB, `-Xmx` 20.35 GiB.

⚡ **`managed.fraction: 0.0` by itself makes RSS worse.** It's still the right setting, since nothing on this backend
uses managed memory and the default 0.4 sets aside 5.9 GiB of a 16 GiB pod for no one. The catch: managed memory is
worked out *before* task heap and task heap is whatever is left (`TaskExecutorFlinkMemoryUtils.java:148-174`), so
every byte you free lands in the heap. Stock 16 GiB pod: task heap 7.13 -> 13.03 GiB, `-Xmx` 7.25 -> 13.15 GiB. That
heap is committed and kept, because Flink emits `-Xms` equal to `-Xmx` (`ProcessMemoryUtils.java:348-349`) and sets no
`AlwaysPreTouch`. Managed memory is just an `AtomicLong` until something claims it, and segments come on demand
(`UnsafeMemoryBudget`, `MemoryManager.java:228-251`), so managed memory nobody claims uses no RSS at all. Pair it
with the pinned overhead or an explicit `task.heap.size`.

`task.off-heap.size` is the trap that looks right: it counts into `MaxDirectMemorySize`
(`TaskExecutorFlinkMemory.java:128`), so it raises a ceiling on JVM direct buffers while SlateDB allocates in Rust
where that ceiling never applied. Replaced S8.1's old `process.size: 10g` example, which left ~1 GiB stranded and hid
the pod size from Flink's own sanity checks. Rewrote S9.2's bullet list and S9.4 step 1.

**Q: "if slatedb uses a lot of jvm memory overhead, does it trigger gc frequently?"**
Three questions in one, and only the third is about GC. Added S9.5 for it.

The reserve is free. Caches and memtables are Rust allocations, and the collector never looks at them. Going from
1 GiB of overhead to 6 GiB adds no collections, because it hands the JVM nothing.

The heap you end up with does set the GC pace, and the two config changes above pull opposite ways. On a 16 GiB pod:
stock `-Xmx` 7.25 GiB, the old `process.size: 10g` advice 4.25 GiB, pinned overhead alone 4.75 GiB, pinned overhead
plus `managed.fraction: 0.0` 8.65 GiB. The pair we recommend lands above stock, so young GCs run no more often than
they do now. Table folded into S8.1.

⚡ **The garbage comes from the FFI boundary, one batch of it per operation.** Read the 0.14.1 binding sources: every
read that returns a value does `new byte[len]` and copies out of the Rust buffer (`FfiConverterByteArray.java:8-13`);
every async call allocates a `UniffiFreeingFuture` plus a handle-map entry (`UniffiAsyncHelpers.java:48-70`, `:101`);
and `pollUntilReady` allocates a fresh `CompletableFuture<Byte>` per poll round, recursing on every `POLL_WAKE`. All
of it short-lived, all of it young-gen, and all of it scales with reads/s and value size, not with state size. At
`max-in-flight-reads`=256 that's 256 of each per batch, plus wake rounds. The levers are the in-flight count and the
value size, not memory config. Writes are cleaner: `lowerIntoRustBuffer` copies into a Rust-owned buffer
(`FfiConverter.java:37-48`), off-heap.

⚠️ **Handles are cleaned up through phantom references.** Every uniffi handle registers a `PhantomReference` against
one daemon thread (`UniffiBackpressureCleaner.java:87-97`, thread `:27-41`), and native memory isn't freed until that
queue drains. That's fine for the per-subtask `Db`/`Admin`/`ObjectStore`. `DbIterator` is the risk, if phase 5 makes
one per record. The binding drains 8 pending cleanups inline on each `register()` (`:46-54`), which turns a backlog
into caller latency instead of growth, and `clean()` is CAS-idempotent, so an explicit close races safely
(`:100-113`). The backend does create iterators now: one per `MapState` scan request, paging 128 entries at a time,
handed back to the executor inside the continuation when a scan doesn't finish and closed when it reaches the end of
its prefix (S15.7c). One per record was the worry and one per scan is what it does, so the phantom queue only fills
if a caller abandons a scan part way.

GC is also no help against the container limit: a Full GC frees no SlateDB memory, and the JVM can't see the cgroup,
so nothing steps in to save you before `exit 137`.

---

## Phase 15 --- Parking idle shards, batching writes, and building the backend

**Q: "if 1 flink task hosts many shards and most are idle, can i close the idle ones and reopen on demand?"**
Yes, and `SlateDbIdleShardParkE2E` measures it. An idle open shard makes 8.0 requests a second with no user traffic,
almost all of it the 1s manifest poll. A parked shard makes **zero** over the same window. At N=16 shards on one
task that's 128 req/s down to 8. Parking has to flush `MEM_TABLE` first, or the writes since the last flush are
gone (S16.2 again, through yet another door). A pinned checkpoint survives the park, `refreshCheckpoint` works on a
shard with no `Db` open at all, and the pin still clones to full state, so an `Admin` is enough to keep a parked
shard alive. Reopening is a sequential open, a different thing from S17.9's two concurrent writers, so no fence.

**Q: "verify how long it takes to reopen a closed instance"**
`SlateDbReopenLatencyBench`. Reopen is p50 7.6 ms and p90 16.8 ms locally at 32 SSTs; a full unpark to first write
is p50 116 ms, and the first `put` is most of that because it waits out a `flush_interval` tick. An unpark costs
about what 12.5 s of idle polling costs, so parking pays back fast.

⚡ **Open cost tracks manifest BYTES, and the request count stays flat as state grows.** The manifest is one object
listing every live SST, so 1 SST to 2048 SSTs takes the manifest from 0.3 KB to 247.8 KB and open from 7.6 ms to
129.7 ms, a 17x climb, while requests per open stay at 25 to 28.

⚡ **Requests per open grow as opens pile up on one path.** Same DB, 26 requests on the first open and 52 by open
#23, because each open leaves manifest objects behind and the next one lists more of them. Park/unpark writes about
3 manifest objects and 2 WAL objects per cycle. Open stays fast anyway, since it reads only the newest manifest, and
the default GC took a 155-object pile back down to 1 at t+6m. So don't turn the GC off on a path you park often.

**Q: "would buffering events and writing in batch beat writing them one by one? write a test"**
`SlateDbBatchWriteBench`. Batching is worth about 14x, and not awaiting durability per write is worth about 1450x.
Both matter, in that order, and the second one is the finding.

⚡ **The 100 ms per awaited write is `flush_interval`. It is a wait, and no work happens in it.** At 100ms a serial
`awaitDurable=true` put costs 97.4 ms; at 20ms it's 24.0 ms; at 5ms it's 6.3 ms. It tracks the setting exactly. Two
ways out, both measured: batch (200.8 us/key durable, since one tick covers the whole batch) or overlap the waits
(406.4 us/key at 256 in flight). The backend does the first with `awaitDurable=false` on top, at 2.3 to 5.0 us/key.

⚡ **Batch size stops paying at a few hundred keys.** 100 keys/batch is 2.5 us/key and 20,000 is 2.9 us/key, so 40x
the buffer buys nothing. Batching also writes no more object-store requests than per-key writes do: 9 against 38 for
20,000 keys.

⚡ **With the WAL off, `awaitDurable=true` never resolves.** There's no WAL flush tick to wait for. The `Db` is
healthy and non-durable puts on the same handle keep working; the wait sits there until a `MEM_TABLE` flush releases
it. So S5E's "put the WAL off" advice and `awaitDurable=true` don't combine. With the WAL on, a tick makes a batch
durable without anyone asking, which means an unclean close 150 ms later keeps it. An unclean close is at least
all-or-nothing: over four runs a 1000-key batch came back 0 or 1000, never a partial count.

⚠️ Check 7 in that bench is flaky and it is the one comparison worth ignoring. It asserts a batch of 1 performs like
a per-key put, which it does, but at 44 to 228 us/key against a 71 to 86 us/key baseline the two are inside each
other's noise on a local store. The other 14 checks are stable.

**Q: "have you done all the slatedb backend implementation?" / "what's missing is operational"**
All nine phases of S15.7 are written, minus SlateDB-backed timers: 4,257 lines across nineteen files, plus 2,275
test lines, and 68 checks over five test classes. Phases 1 to 7 are S15.7a and S15.7c. Phases 8 and 9 are S15.7d:
23 SlateDB gauges in Flink's metric group, a `settings.<key>` passthrough validated on the JobManager, checkpoint
refresh from `notifyCheckpointComplete`, and a sweep for pins a crash orphaned.

⚡ **Building the lifecycle turned up a bug that made every job unrecoverable from a task failure.** A restore is a
clone, and SlateDB refuses to clone a database onto itself. A subtask that restarts inside the same job comes back
with the same `JobID`, so the same path. Flink's region failover restarts the whole pipelined region, so every
subtask in it re-opened on the path it just died on, and the job burned its restart attempts and died. No earlier
test caught it, because a restore from a retained checkpoint is a new job with a new path. Generation directories
`<root>/<job>/<operator>/<subtask>/g<n>` fix it, and they'd be needed anyway: a clone into an occupied path succeeds
and keeps what it finds, so reopening in place would resurrect writes Flink is about to replay. Details, and the
probe findings behind them, in S15.7d and S15.7b.


## Phase 16 --- What a production-shaped module learned

The PoC turned into a keyed-state module on SlateDB 0.17.0 and Flink 2.x on JDK 25. It runs as the state layer of
a shadow deployment of a stateful streaming job. Running it found things no MiniCluster
test here did. Four were bugs, each with a regression test in the module: same-key write reordering under
backpressure, every future completing on the JVM-wide common pool, checkpoints that did not wait for in-flight
writes, and a generation sweep that deleted a generation another subtask still needed. Two were config incidents: a
store URL with a path, and a 10 s manifest poll that slowed every checkpoint. The design held up: one db per subtask,
clip on scale-out, merge on scale-in, a length-prefixed map key, pins pruned then refreshed. One part of this PoC's
advice did not: the S13 hybrid was built and removed. README S16.26 has the full list, and items 35-43 below record
the corrections.

---

## Final test scorecard (30 tests, laptop/MiniCluster only)

| Test | Verifies | Result |
|---|---|---|
| `flink-1.20-poc` | S3/S0/S13.5 key groups, signatures, ownership (1.20) | ✅ |
| `flink-2.3-poc` | S0/S15.2 async-state exists + enforced (2.3) | ✅ |
| `slatedb-verify` | S12.8 clone-restore exactly-once (standalone) | ✅ |
| `FlinkSlateDbE2E` | S6.1-6.6 Flink operator + SlateDB composed | ✅ |
| `FlinkSlateDbRecoveryE2E` | checkpoint + failure + recovery = exactly-once | ✅ |
| `SlateDbRescaleE2E` | S6.4 rescale merge, both directions | ✅ |
| `FlinkHybridTieringE2E` | S13 RocksDB-hot + SlateDB-cold | ✅ |
| `SlateDbCompactionE2E` | S7 compaction + no data loss | ✅ |
| `FlinkShardPerBucketParallelE2E` | S4/S4.1/S12.7 P=4 shard-per-bucket, shared cache | ✅ |
| `SlateDbGcE2E` | S7/S16.13 orphans pinned by 900s compactor checkpoint | ✅ |
| `SlateDbGcLongE2E` | S16.13 orphans deleted after 900s (~17-min run) | ✅ |
| `ReadYourWritesE2E` | S16.15 RYW before flush (put/overwrite/delete/RMW/scan) | ✅ |
| `FlinkSerdeSlateDbE2E` | S16.16 Flink TypeSerializer <-> SlateDB byte[] | ✅ |
| `SlateDbMergeSplitE2E` | S16.17 RFC-0004 projection + union (600 keys) | ✅ |
| `SlateDbFencingE2E` | S17.9 2nd writer fences 1st | ✅ |
| `SlateDbTtlE2E` | S17.6 TTL frees space at compaction, not on read | ✅ |
| `FlinkRescaleSavepointE2E` | S16.18 savepoint P2->P4->P1 + projection/union; exactly-once | ✅ |
| `FlinkRescaleCheckpointE2E` | S16.19 checkpoint P2->P4->P1; exactly-once | ✅ |
| `SlateDbSharedFoyerCacheE2E` | S16.20 shared FoyerCache, scope_id keeps DBs apart | ✅ |
| `SlateDbDiskCacheE2E` | S16.21 object_store_cache root_folder -> 768 files | ✅ |
| `SlateDbCompressionE2E` | S16.22 Zstd 10.24x; per-SST codec; switching safe | ✅ |
| `SlateDbMetricsE2E` | S18 43 metrics / 125 series; real catalog | ✅ |
| `SlateDbIdleShardParkE2E` | S15 park an idle shard: 8.0 req/s -> 0, reopen safe, pin survives | ✅ |
| `SlateDbReopenLatencyBench` | S15 unpark cost: p50 7.6 ms open, flat in state size | 📊 |
| `SlateDbBatchWriteBench` | S15 batching ~14x, non-durable ~1450x; 14 of 15 checks (7 is flaky) | ⚠️ |
| `SlateDbStateBackendLoadTest` | S15.7a `StateBackendLoader` by FQCN, config resolution, 7 rejections (23 checks) | ✅ |
| `SlateDbBackendJobTest` | S15.7c 5 async state types + TTL, checkpoint, cancel, restore (12 checks) | ✅ |
| `SlateDbRescaleJobTest` | S15.7c 2->4->2->1, projection + copy-and-remap (14 checks) | ✅ |
| `SlateDbCheckpointLifecycleTest` | S15.7d `refreshCheckpoint` + rate limit, orphan sweep, restart in place (16 checks) | ✅ |
| `SlateDbFailoverJobTest` | S15.7d a task failure inside a running job (3 checks) | ✅ |

The last five are the state backend's own tests. They are check suites rather than single tests: 68 checks between
them, all passing, run under JDK 25 against a `file:///` store (S15.7).

## Bugs / corrections from running (⚡)

1. **`flush()` is not a manifest commit** --- you lose state with no warning; you need a memtable flush (S16.2).
2. **Flink 1.20 & 2.3 run on JDK 25** --- you can work around the clash (S16.3). In a real image you also need to
   overlay a Java 25 JRE (no upstream Java 25 Flink image exists) and remove `-Djava.security.manager=allow` from
   Flink's `config.sh`, which JDK 24+ refuses to start with.
3. **`withProjectionRange` really does cut the data** (S16.9).
4. **`fromData` drains at once** --- you need a throttled source.
5. **Java records break Kryo on JDK 25** --- use POJOs.
6. **`ObjectStore.resolve` needs an empty path** and the db name on the builder (S16.7).
7. **`Settings.set` takes JSON values** (S16.11).
8. **Space comes back about 15 minutes late** --- a hardcoded 900s compactor checkpoint (S16.13).
9. **Serialization is cheap; the async round trip is what costs** --- ~4 us to copy vs ~44 us to await (S16.14).
10. **`run-compactor`'s built-in worker writes uncompressed SSTs** --- `CompactorBuilder` has no compression field;
    use `--no-embedded-worker` plus `run-worker` (S7.1a).
11. **`l0_sst_size_bytes` caps SST size and sets no minimum** --- every checkpoint barrier freezes the memtable, so
    short intervals write small L0 SSTs whatever the throughput (S8.1).
12. **You get 4 L0 SSTs of headroom before a stall, not 8** --- `min_compaction_sources`=4 is where compaction
    starts (S8.1).
13. **"Cut `max_unflushed_bytes` to 64-128 MiB" was wrong** --- go below `l0_flush_parallelism` x
    `l0_sst_size_bytes` = 256 MiB and you buy a stall. Use 384 MiB (S8.1/S9.4).
14. **`max_sst_size` defaults to 256 MiB, not 1 GiB** --- S5D took the number from an example in a doc comment (S5D).
15. **Distributed compaction already ships; it isn't on a roadmap** --- claim protocol and CLI both checked (S7.1).
16. **A second compactor coordinator breaks the whole DB handle** --- the fenced background task spreads through
    `DbStatusManager` to every get and put (S7.1b).
17. **`max_unflushed_bytes` bounds less than it looks like it does** --- the active memtable, in-flight L0 encodes,
    and compaction read-ahead all sit outside it: ~2.1 GiB/DB at peak against 1.66 GiB budgeted (S8.1/S9.1).
18. **S9.1c's "read-through, never write-through" was wrong** --- the L0 flush passes `write_cache = true` and
    inserts blocks and the index; only WAL and compaction output skip the cache (S9.1c).
19. **`managed.fraction: 0.0` on its own raises RSS** --- managed memory is worked out before task heap, so freeing it
    swells the committed heap (`-Xms` == `-Xmx`), and managed memory nobody claimed used no RSS to begin with. Pin
    JVM Overhead in the same change (S8.1/S9.2).
20. **The garbage comes from the FFI boundary. The native reserve makes none of it** --- a `byte[]` per read, a
    future plus a handle-map entry per async call, another future per poll round. The collector can't see the Rust
    side at all (S9.5).
21. **A subtask that restarts in place cannot clone onto its own path** --- SlateDB refuses with "parent path must be
    different from the clone's path". Flink restarts the whole pipelined region on one task failure, so every subtask
    in it re-opens on the base path it just died on, and every job was unrecoverable from a task failure. Generation
    directories `<root>/<job>/<operator>/<subtask>/g<n>` fix it (S15.7d).
22. **A clone into an occupied path succeeds and keeps what it finds there** --- so reopening in place would also
    resurrect writes the checkpoint doesn't contain and Flink is about to replay. The second reason generations are
    not optional (S15.7d).
23. **`Admin.listCheckpoints` takes a name filter, not a path** --- pass the db path and it returns nothing. `null`
    returns every pin, which is what a sweep needs (S15.7d).
24. **`Settings.set` accepts an unknown key silently** --- no throw, and the resulting JSON is byte-identical. A
    misspelled `settings.*` key would never fail, so the backend compares the JSON before and after and rejects the
    key on the JobManager (S15.7d).
25. **SlateDB installs a no-op metrics recorder unless you ask for one** --- `DbBuilder.withMetricsRecorder` is the
    only way to get numbers out; without it every counter reads zero (S15.7d).
26. **`metricByNameAndLabels` matches the label list as given** --- `db_cache.access_count` carries `entry_kind` and
    `result`; pass one label, or both in the wrong order, and it returns null with no error. Scan `metricsByName`
    instead (S15.7d, correcting S18.2's own code sketch).
27. **`readManifest(null)` is the cheap existence check** --- ~1 ms and null on a path with no database, where
    `listCheckpoints` throws and took 303 ms (S15.7d).
28. **The 100 ms per awaited write is `flush_interval` and nothing else** --- drop the setting to 5ms and the write
    costs 6.3 ms. Not awaiting durability is worth ~1450x, which is far more than batching's ~14x (S16.25).
29. **With the WAL off, `awaitDurable=true` never resolves** --- there is no WAL flush tick to wait for, so the wait
    sits there until a `MEM_TABLE` flush releases it. S5E's WAL advice and this flag don't combine (S16.25).
30. **Batch size stops paying at a few hundred keys** --- 100/batch is 2.5 us/key and 20,000/batch is 2.9 (S16.25).
31. **Open cost tracks manifest bytes; the request count stays flat as state grows** --- 1 to 2048 SSTs moves open
    from 7.6 ms to 129.7 ms and leaves requests at 25 to 28, because the manifest is one object (S16.24).
32. **Requests per open climb as opens pile up on one path** --- 26 on the first open, 52 by open #23 on the same DB,
    until GC catches up. So don't disable GC on a path you park and unpark often (S16.24, S16.23).
33. **S8.1's idle-request arithmetic was right** --- it predicted 7.9 req/s off the source and the measurement came
    back 8.0. The only cell of that section anyone has run (S16.23).
34. **Unnamed pins made bootstrap discovery impossible** --- `createDetachedCheckpoint(new CheckpointOptions(null,
    null, null))` pinned a checkpoint with nothing on it saying which Flink checkpoint it belonged to, and nothing
    correlating one shard's pin with another shard's from the same global checkpoint. Losing `_metadata` lost the
    only place that mapping ever lived. Naming the pin from `ctx.getCheckpointId()` is the whole fix, additive to
    the existing restore path (S19).
35. **Unawaited writes to one key can land out of order** --- under backpressure, 1,000 unawaited puts to one key
    ended at 686, 211, 113 or 494 instead of 999, with no error. S6.2 used to call blind async writes safe. Writes to
    one key must wait for the previous write to that key (README S6.2).
36. **Futures complete on `ForkJoinPool.commonPool()`, not on a Tokio thread** --- without an `Executor`, one busy
    subtask stalls every other subtask in the JVM, and a blocked common pool stops SlateDB (README S5.1).
37. **A checkpoint must wait for in-flight steps and pending writes** --- and fail once any write has failed (README S6.3).
38. **A generation sweep must protect every generation the restored checkpoint references** --- protecting only the
    shard's own sources broke a scale-up restore after the pins expired (README S15.7d).
39. **A 10 s `manifest_poll_interval` is not a safe ceiling** --- S8.1's table allowed it. One state at 10 s made the
    whole function's checkpoints take 30-60 s. Keep it at 1-2 s.
40. **Checkpoint lifetimes under 1 hour race the checkpoint interval** --- GC deleted a checkpoint Flink still
    considered restorable (README S15.7d).
41. **Flink's `AsyncWaitOperator` is not rescale-safe for keyed state** --- its in-flight records carry no key group,
    so they can replay on a subtask that does not own the key (README S6.2).
42. **An empty handle list on restore must fail** --- the two rescale mains used to open an empty db there. They now
    throw.
43. **The RocksDB-hot/SlateDB-cold hybrid (S13 Pattern 1) was built and removed** --- too complicated for its
    benefit. The module reads SlateDB on every event.

## Still unverified (need real object storage + load)

Partly answered since: the shadow deployment runs on real S3. It confirmed the store-URL path rejection on `s3://`
and the manifest-poll checkpoint latency, and found the bugs in items 35-38. Nothing below has been measured there.

- S8 L0 write-stall backpressure, and every cell of the S8.1 throughput x checkpoint-interval matrix
  (arithmetic off the source; nothing run under load). The idle request rate is the one exception, measured at
  8.0 req/s in S16.23 against the 7.9 predicted.
- S9/S9A memory OOM and disk contention. (GC timing checked in S16.13; memory never measured.) The S8.1 per-cell
  TaskManager numbers are arithmetic over source defaults --- nobody ever read RSS off a running process, and the
  x1.25 fragmentation factor is still a rule of thumb. The Flink half of that arithmetic (Total Flink Memory,
  `-Xmx`, `MaxDirectMemorySize` for a pinned overhead) comes straight out of the 2.3.0/1.20.3 derivation code, but no
  TaskManager was ever started with those settings to see which JVM flags Flink really emits.
- S9.5 GC behavior. The allocation sites come off the binding sources, but no GC log was ever collected: no measured
  allocation rate in MB/s, no pause histogram, no proof that the per-read `byte[]` stays in the young gen under load.
  The `DbIterator` phantom-reference worry is still a reading of the code. Phase 5 exists now and the executor
  does page `MapState` scans through a `DbIterator` (S15.7c), but no GC log was collected against it either.
- S14 resharding that **changes maxParallelism**. (Rescale at fixed maxParallelism is checked: S16.18, S16.19.)
- ~~Savepoint-rescale.~~ ✅ S16.18. ~~Checkpoint-only rescale.~~ ✅ S16.19.
- Every S11 operational risk: S3 tail latency, format stability, fencing under real concurrency. Request cost now has
  a model in S8.1, but no one has seen a bill.
