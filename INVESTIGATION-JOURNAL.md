# SlateDB-in-Flink --- Investigation Journal

Chronological record of the prompts and discussion behind this PoC and `README.md`.
Faithful reconstruction, not verbatim. Corrections from running code are noted.

Method: verify against source, not memory. Checked against SlateDB 0.14.1, its UniFFI Java binding
(`javap`), Flink 1.20/2.3 docs, and tests. Findings from running only: ⚡.

---

## Phase 0 --- Warmup: SlateDB vs RocksDB

**Q: "what do you think of slatedb versus rocksdb"**
Local-disk us (RocksDB) vs disaggregated object-storage ms (SlateDB). RocksDB: mature, lowest latency.
SlateDB: elastic, cheap for large state, pre-1.0, write-batch + read-cache tuned. Flagged ForSt as the
native disaggregated option.

---

## Phase 1 --- How Flink state works, and the SlateDB idea

**Q: "how does flink track key range of a rocksdb instance"**
Key groups, not arbitrary ranges. `keyGroup = murmurHash(key.hashCode()) % maxParallelism`; one RocksDB =
one subtask = one contiguous `KeyGroupRange`. Byte prefix on disk makes key-group ranges = byte ranges.
Rescale: intersecting handles, `deleteRange`-clip, merge.

**Q: "does flink expose KeyGroupRange to processfunction"**
Not directly. Reconstructable via `KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(maxP, p, idx)`.
Runtime-internal, no stability guarantee. (Later ✅ in both PoC modules.)

**Q: "if i use slatedb in a flink processfunction, can i do similar rescaling"**
Not automatically --- SlateDB is outside the keyed-state backend. By hand: possible, potentially cheaper
(object-store data is node-addressable). Flagged single-writer fencing and the exactly-once trap (S3 writes
durable independent of Flink checkpoints).

**Q: "i don't like forst, its a bad design."**
Fair critique (async-API burden, LSM-on-object-storage mismatch, leaky local cache, C++ fork maintenance).
Counterpoint: ForSt is integrated (checkpoint, rescale, timers) --- exactly what the SlateDB path must rebuild.

**Q: "how the design would look like if i do this One DB per subtask (RocksDB-style)"**
Key-group-prefixed keys, `CheckpointedFunction` with union list state, rescale merge loop (clone, scan-copy,
logical clip). Open questions: clone-from-checkpoint semantics, range-delete existence.

---

## Phase 2 --- Verifying the SlateDB API against source

**Q: "yes" (verify clone + range delete)**
✅ `create_checkpoint` + `create_clone` (shallow, shares SSTs). ❌ **Range delete absent** --- logical
clipping mandatory. Bonus: `merge` operator + transactions exist.

**Q: "yes" (shipped crate vs RFC)**
**0.14.1** (2026-07-01). checkpoint ✅. clone ✅ but it's a **builder** (`CloneBuilder`), not a free function
--- earlier sketch was wrong. range delete ❌. `merge`/`begin`/`scan` present.

**Q: "slatedb api is async, how do i integrate with flink?"**
Official **Java binding** (`io.slatedb:slatedb-uniffi`) exposes `CompletableFuture`. Blocking
`KeyedProcessFunction` (safe RMW) vs `RichAsyncFunction` (unsafe for RMW). Mailbox path = rebuilding ForSt.

**Q: "yes" (CloneBuilder + CloneSourceSpec)**
`CloneSourceSpec { path, checkpoint: Option<Uuid>, projection_range }`. `build()` is async terminal.

**Q: "yes and yes" (binding Java signatures)**
Corrections: checkpoint on **`Admin.createDetachedCheckpoint`**, NOT `Db`. `close` = **`shutdown`**.
`put`/`merge` return `WriteHandle`. Builders **not chainable** (void setters). `AdminBuilder.build()` **sync**.

**Q: "yes" (AdminBuilder)**
`AdminBuilder(path, store).build()` sync. Void setters, not fluent.

---

## Phase 3 --- Compaction, backpressure, memory, disk

**Q: "how do i run compaction for slatedb within flink?"**
Compactor **embedded by default** (inside TaskManager JVM). Also: standalone sidecar (`run-compactor`) or
distributed (thought RFC-only here; Phase 15 found it shipped). Disable via `compactor_options.worker = null`.
Single-writer invariant.

**Q: "does compaction block writes?"**
No (reads immutable SSTs, coordinates via **CAS + epoch fencing**). But writes stall via **L0 backpressure**
when compaction falls behind.

**Q: "yes" (L0 threshold + defaults)**
`l0_max_ssts_per_key` = write-stall driver (default **8**); `l0_max_ssts` = manifest bookkeeping.
`poll_interval=5s`, `max_unflushed_bytes=1GiB`, `l0_sst_size_bytes=64MiB`. The `8 x 5s` = bursty stalls.

**Q: "how does slatedb use java memory? which flink memory section?"**
**100% native/off-heap** (FFM). **No Flink-managed section** --- **silent container OOM** (`exit 137`).

**Q: "yes" (block cache + builder wiring)**
`DEFAULT_BLOCK_CACHE_CAPACITY=512MiB` + `128MiB` meta = **640MiB/DB**. Feature-gated on `foyer`/`moka`.

**Q: "does slatedb spill to disk? can i limit memory?"**
**No spill.** Evicts cache and applies backpressure under pressure. Limits are **soft** (async eviction
overshoots). ~**1.66 GiB/DB** at defaults --- Phase 15 found the real peak is ~2.1 GiB, because
`max_unflushed_bytes` excludes the active memtable and the in-flight L0 encodes. Moka cache approximate.

---

## Phase 4 --- The design doc, then hybrid tiering

**Q: "gather all infos in a design doc"**
Produced `slatedb-flink-integration-design.md` (S0-S12), later folded into `README.md`.

**Q: "combination of rocksdb + slatedb ... 1 day hot, older cold"**
Pattern 1 (write-through, SlateDB authoritative) simple; Pattern 2 (true demotion) harder.
Consistency: write cold before clearing hot, hot-wins reads, tie SlateDB cp id into Flink state.

**Q: "explain the async/mailbox path"**
✅ `onTimer`/`processElement` synchronized; ✅ TTL has **no** expiry callback (timers only); ✅ checkpoints
snapshot at clean record boundaries. Building the `MailboxExecutor` path = rebuilding ForSt.

**Q: "yes"** --- added S13 (hybrid tiering).

---

## Phase 5 --- Version matrix, resharding, gap analysis

**Q: "i use flink 1.20" + "verify 2.3 too"**
**1.20**: no ForSt, no async state, deprecated RuntimeContext getters present. **2.3**: ForSt,
`enableAsyncState()`, `state.v2`, getters **removed**. Neither exposes `getMailboxExecutor()` on
RuntimeContext (correction). Added S0.1 decision guide.

**Q: "yes" (JAR cache features)**
`features=["all"]` includes `foyer`+`moka` --- JAR ships cache **ON**, ~1.66 GiB/DB budgeted (~2.1 GiB peak,
Phase 15).

**Q: "does spinning up many slatedb instances hurt?"**
N/P instances per subtask; costs multiply. ✅ Tokio runtime process-wide (no thread explosion); ✅ `DbCache`
shareable. ❌ `max_unflushed_bytes` + compactors per-instance. **Corrected "fixed small DB count" claim.**

**Q: "yes" (cache namespacing)**
`CachedKey { scope_id, sst_id, block_id }` --- shared cache **collision-safe**. (Later ✅ at P=4.)

**Q: "how to reshard if bucket size changes?"**
Changing bucket size = state migration. **Decouple logical shard from physical DB** (fine granularity =
free re-map). No native split/merge; clone-with-projection is the split tool. `maxParallelism` fixed forever.

**Q: "what's missing to replace rocksdb statebackend?"**
Blocker: sync/async execution-model mismatch. Engine gaps: **range-delete** absent, **compaction filter** ❌ not
in Java binding. Most of "what's missing" = reimplementing ForSt with a SlateDB core.

**Q: "verify all API needed is in java"**
All needed types present. Corrections: `CheckpointCreateResult.id()` is **String**;
`DbReader.withCheckpointId` confirms rescale-read path; `CheckpointScope` not bound (not needed).

---

## Phase 6 --- Correctness deep-dive (the showstoppers)

**Q: "any major risk you're not confident about?"**
Showstoppers: (1) exactly-once restore **unverified**, (2) failover fencing window, (3) pre-1.0 format
stability, plus operational unknowns (tail latency, S3 cost, no production precedent).

**Q: "yes" (exactly-once restore + fencing)**
✅ Pinned **reader** excludes post-checkpoint WAL. ❌ **Writer reopen RESURRECTS post-barrier WAL**
(`fence.rs`). Fencing window exists.

**Q: "yes" (WAL-replay code)**
`db_reader.rs`: checkpoint-pinned reader bounds replay by manifest. `fence.rs`: writer reopen scans and
resurrects. Restore must use **clone-from-checkpoint**, not writer reopen.

**Q: "yes" (clone.rs WAL handling)**
✅ **RESOLVED SAFE.** `clone.rs` bounds WAL copy to `[replay_after_wal_id+1, next_wal_sst_id)` from
checkpoint state --- post-checkpoint WAL not carried over. Exactly-once via clone-on-restore is **sound**.

**Q: "yes"** --- produced `CloneRestoreExactlyOnceTest.java` (later `slatedb-verify`).

---

## Phase 7 --- Building & running the PoC

**Q: "create flink-slatedb-poc ... sample apps ... docker compose"**
✅ `io.slatedb:slatedb-uniffi` on Maven Central; ⚡ **JAR is Java-22 FFM (class version 66)**, collides
with Flink's JVMs. Inspected JAR: fat multi-platform native libs. Normal Maven dependency works.

**Q: "spin up 2 flink projects, ignore docker"**
Built `flink-1.20-poc` (JDK 11) and `flink-2.3-poc` (JDK 17). ✅ Both compile. JDK 11/17 `javac` **cannot
read** Java-22 classes --- SlateDB code moved to `slatedb-verify` module (JDK 22+). Installed Temurin 25.

**Q: "impossible to run slatedb with flink?"**
⚡ **No.** **Flink 1.20 AND 2.3 both run on JDK 25** with `--add-opens`. Surmountable but officially
unsupported. Corrected "showstopper" framing.

---

## Phase 8 --- End-to-end and higher-fidelity tests

**Q: "do it" (end-to-end)**
Built `FlinkSlateDbE2E`: real Flink operator + SlateDB, clone-restore exactly-once. ⚡ **Silent-data-loss bug:
`flush()` != manifest commit.** `Db.flush()` is WAL-only; needs **memtable** flush via
`flushWithOptions(MEM_TABLE)`. ⚡ `ObjectStore.resolve` needs empty path + db-name to builder.

**Q: "anything not verified?"**
Only ~20-25% verified. Central thesis (SlateDB embedded in running Flink job) not yet run end-to-end.

**Q: "test rescale"**
`SlateDbRescaleE2E`: ✅ downscale 3-to-2 and upscale 2-to-4, all invariants hold. ⚡ **Projection physically
clips** (stronger than assumed).

**Q: "yes" (recovery)**
`FlinkSlateDbRecoveryE2E`: real `enableCheckpointing` + induced failure + recovery. ✅ Every key exactly 10 ---
exactly-once. ⚡ Source offset must checkpoint in lockstep with SlateDB checkpoint id.

**Q: "yes" (hybrid)**
`FlinkHybridTieringE2E`: RocksDB-hot + SlateDB-cold. ✅ Demote/promote/hot-wins, exact counts (demotions=5,
promotions=2). ⚡ Java records break Kryo on JDK 25 --- use POJOs.

---

## Phase 9 --- Being pushed to test what actually matters

**Q: "any major risk?"**
Correctness strong. Remaining: unsupported JVM, pre-1.0 stability, zero precedent, **everything operational**.
My tests are gentle.

**Q: "tested parallelism > 1?"**
**No.** Every SlateDB test ran at P=1. Pure-Flink used P=2/3 but no SlateDB.

**Q: "test shard-per-bucket? compaction?"**
- `SlateDbCompactionE2E`: ✅ L0 peak then drain, **2000 keys intact**. ⚡ `Settings.set` takes JSON values.
- `FlinkShardPerBucketParallelE2E`: ✅ **P=4, 16 shards, 16 concurrent DBs**, shared cache; 800 keys each
  exactly 3. First P>1 embedded test; S12.7 collision-safety **live**.

**Q: "why did you miss those? test everything else."**
I'd treated the **first green checkmark as done**. Produced coverage audit. Still untested (need real infra):
S8 backpressure, S9/S9A memory-OOM, S14 reshard, real savepoint-rescale, all S11 operational risks.

**Q: "move design doc into readme"** --- done. **"collect prompts in markdown"** --- this file.

---

## Phase 10 --- Breaking the Java-22 floor (the JNA binding)

**Q: "can you change the binding to support java 11/17?"**
Published binding is **100% machine-generated** `java.lang.foreign` / FFM code. Bytecode major 66, 40 classes
on FFM, zero JNA. `Arena` (JEP 454) = hard **Java 22** floor. But the native lib exports plain **C ABI** (441
symbols), and UniFFI's Kotlin backend uses **JNA** (Java 8+) --- the floor is a packaging choice. ⚡ The POM
declares JNA but generated code never calls it (JNA = platform detection only; FFI = all FFM).

**Q: "yes" (regenerate on JDK 17)**
Built `uniffi-bindgen` 0.31.1 + native lib, generated **Kotlin/JNA** binding (19k lines, 167 `suspend` fns),
**ran on JDK 11, 17, AND 25 --- all PASS**, no `--enable-native-access`. ⚡ Two costs: (1) **uniffi-0.31
codegen bug** --- `message` property collides with `Throwable.message`, won't compile (patched 7 sites);
(2) **version lockstep** --- clone HEAD vs published `.dylib` = `UnsatisfiedLinkError`. Also: `suspend` fns
need a Kotlin bridge for Java callers.

**Q: "yes" (fold into PoC)**
Built **`slatedb-jna-j11`**: binding from **`v0.14.1`** tag + patch + Kotlin bridge + Java driver. **PASS on
JDK 11, 17, 25** reusing published native lib. Java-22 floor removable, at the cost of a binding fork (S17).

---

## Phase 11 --- Orphan cleanup, serialization, read-your-writes, serde, compaction control, merge/split

**Q: "does slatedb clean up orphan files after compaction?"**
Source: background GC (60s interval, 300s `min_age`) deletes orphaned SSTs.

⚡ **Wrong.** With `min_age=1s`, GC deleted **nothing**. Falsified four hypotheses via DEBUG logs. Truth: **on
every manifest commit the compactor writes a checkpoint with hardcoded 900s expiry**
(`compactor_state_protocols.rs:250`), pinning just-compacted SSTs. Orphans survive **~15 min regardless of
`min_age`.** 17-min run: files **15 to 7 at t+900s to 4 at t+930s**. Answer: **yes, but ~15 min lag, not tunable
from Java.** Added `SlateDbGcE2E` + `SlateDbGcLongE2E`, README S16.13/S9A.

Also (source-verified): **Bloom filters** on by default (10 bits/key). **Foyer vs Moka**: both = in-memory block
cache; foyer default + has disk variant, moka memory-only. **~1000 DBs**: ~1.1 GiB/DB native memory = OOM;
mitigate with shared cache + fewer physical DBs.

**Q: "serialization overhead?" -> "benchmark it"**
⚡ `SlateDbMarshalBench` (memory:///, cache hits). **Serialization cheap** (~4 us/op memcpy, 16 B-16 KB).
**Async round-trip dominates** (~44 us serial; pipeline 256 = ~97k/s). ~1 ms/batch PUT = `await_durable` WAL
flush. All swamped by S3 (~100-200x). Guidance: pipeline, `WriteBatch`, avoid chatty awaits. S16.14.

**Q: "read-your-writes before flush?"**
✅ `ReadYourWritesE2E`: 8 checks pass (put-get, overwrite, delete, RMW x500, 2000 keys, scan, durable=false).
**RYW guaranteed within a single instance before any flush.** Memtable gives RYW; flush governs crash-safety.
S16.15.

**Q: "serialize java objects like flink does in rocksdb?"**
✅ `FlinkSerdeSlateDbE2E`: Flink's `TypeSerializer` + `DataOutputSerializer`/`DataInputDeserializer`, same as
`RocksDBValueState`. 1000 POJOs round-trip intact. ⚡ Collection fields must be mutable (`ArrayList`); use
POJOs not records. Block cache caches bytes not objects --- rely on it by default; on-heap object cache only if
deserialize is a profiled hotspot. Schema evolution = the one RocksDB feature to rebuild. S6.1a/S16.16.

**Q: "trigger compaction from downstream? pause/resume writer?"**
Premise doesn't hold: (1) compaction non-blocking (CAS+epoch, no lock); (2) Java binding read-only
(`CompactorStateView`), can't trigger; (3) Flink has no back-edge. ⚡ **Own non-blocking test abandoned** --- L0
backpressure (~9s pauses) inseparable from compaction on a laptop. Cited SlateDB's own `test_compactor_compacts_l0`
(`compactor.rs:1602`). S7.3.

**Q: "RFC-0004 projection/union for merge/split?"**
`SlateDbMergeSplitE2E`: 600 keys, split (projection), union back. ✅ All 5 checks pass. RFC rules: union needs
non-overlapping + adjacent ranges, WAL flushed to L0 first. Clean RFC way to do S6.4 rescale. S16.17.

---

## Phase 12 --- Systematic RFC gap sweep (all 28 RFCs)

**Q: "look through each rfc for gaps"**
6 parallel readers over 28 RFCs, re-verified against v0.14.1 source/JAR. Gaps found:
- **Conditional-write requirement** (RFC 0001, VERIFIED): manifest CAS, fencing, exactly-once all require
  conditional PUT (S3 since Aug-2024). Never stated, never tested. **The headline gap.**
- Detached-checkpoint lifecycle (0004/0005): expiry breaks Flink restore; no-expiry leaks; no `Db::destroy`;
  iterator invalidation can truncate rescale scan-copy.
- Big-endian key-group prefix (0016 rejected = bytewise-lexical forever): never stated, projection breaks without.
- Segment-oriented compaction (0024, VERIFIED bound): 3rd layout option; S4 omitted.
- No observability plan (0021, VERIFIED `DefaultMetricsRecorder` bound).
- Corrections: TTL cleanup DOES work from Java (VERIFIED) --- S15.3 was wrong. `await_durable=true` NOT mandatory
  for exactly-once --- S7.3 overstated. Also: `withWalObjectStore`, `CloseReason.Fenced`, CDC/`WalReader` shipped,
  wall-clock-only TTL.
Folded into **README S18** + corrections to S7.3/S15.3.

**Q: "verify from actual test?"**
- ✅ **Fencing (S18.9):** 2nd writer fences 1st; throws `Error.Closed{reason=FENCED}`. Signal is real.
- ⚡ **TTL (S18.6): WRONG.** Sweep AND first doc-fix both wrong. `get` after TTL still returns value; expiry
  only on compaction merge. TTL is **lazy compaction-reclamation, not read-time expiry**. Flink cold tier must
  filter itself. Second correction the tests caught. Rewrote S18.6/S15.3.

**Q: "test full savepoint-rescale fused with projection/union?"**
`FlinkRescaleSavepointE2E`, flagship test. Real MiniCluster: **P=2 -> P=4 -> P=1** via savepoints. Union list
state redistributed; each subtask unions intersecting old shards with projection. Every key **exactly 9**.
Graduates S6.4 from inferred to **verified**. Scope: single-JVM, `file:///`. S16.18.

---

## Phase 13 --- JDK-25 sweep + Flink-2.3-supports-25 fact-check

**Q: "flink 2.3 supports java 25?"**
**NO.** 2.3.0 lists Java 17 (default) and 21 (experimental) only. S0/S16.3 ("runs but unsupported") was correct.

**Q: "try java 25 for all tests"**
**All green** on Temurin 25.0.3: `flink-1.20-poc` ✅, `flink-2.3-poc` ✅, `slatedb-verify` ✅, 13 e2e mains ✅.
Needed `--add-opens`. **Demoted S17/`slatedb-jna-j11` to FALLBACK-ONLY** (kept for platforms pinned below JDK 22).

**Q: "cache eviction? metrics?"**
Eviction: SlateDB evicts **blocks** not records (moka = W-TinyLFU, foyer = S3-FIFO). `SlateDbMetricsE2E`: wired
`DefaultMetricsRecorder` (default is no-op!). ⚡ **Real catalog: 43 names / 125 series**; several RFC names were
WRONG (e.g. `object_store.request_duration_seconds` not `db.request_duration_seconds`). Wrote **S19
Observability**. Two compile fixes: `snapshot()` returns immutable list; `MetricValue` exposes `.v1()` not
`.value()`.

---

## Phase 14 --- Cache sharing, disk cache, checkpoint-vs-savepoint reshard

**Q: "share foyer cache between instances?"**
`SlateDbSharedFoyerCacheE2E` (S16.20): one cache, 4 DBs, **same keys, different values** --- each reads its own
(`crossContaminated=0`). `scope_id` namespacing collision-safe.

**Q: "foyer disk directory? CachedObjectStore vs foyer?"**
Binding exposes **only memory-only `FoyerCache`**. Disk/hybrid `FoyerHybridCache` **NOT bound** --- unreachable
from Java. Reachable local cache = **object-store cache** (`CachedObjectStore`), a different layer, configured
via `root_folder`. `SlateDbDiskCacheE2E` (S16.21): **768 cache files**, reads correct. **Corrected S9.1a**.

**Q: "reshard from checkpoint or strictly savepoint?"**
`FlinkRescaleCheckpointE2E` (S16.19): P2-P4-P1 with **no savepoint**, exactly-once (every key=9). Rescaling
does **not** require a savepoint; retained checkpoints suffice. ⚡ Harness: no-logging + infinite restart =
silent failure loop --- fixed with `noRestart()` + `requestJobResult`.

**Q: "how are writes cached for read?"**
Answered "read-through, not write-through" --- **wrong, corrected in Phase 15.** Fresh writes are served from the
memtable, and WAL + compaction output do skip the cache, but the L0 flush inserts blocks and index directly. S9.1c.

**Q: "compression? codec change break files?"**
`SlateDbCompressionE2E` (S16.22): default OFF; all four codecs compiled in. Zstd: 468,933 to 45,780 bytes
(10.24x). Each SST footer stores its codec --- switching safe (proved with mixed-codec DB). PascalCase enum
(`"Zstd"` not `"zstd"`). Standalone compactor should match writer's codec.

---

## Phase 15 --- Config tuning: poll intervals, sidecar compaction, the recommendation matrix

All source-derived against 0.14.1. Nothing here was run; S8.1 says so in its first line.

**Q: "good default for `manifest_poll_interval` in Flink?"**
Keep the 1s default. It is the writer's only route out of an L0 stall, and `Db::refresh_manifest()` has no Java
binding, so there is no manual escape hatch. Each poll is 3 object-store requests.

**Q: "`compactor_options.poll_interval` and `commit_compacted_interval`?"**
Four independent tickers, not one loop. Coordinator: `poll_interval` 5s to `PollManifest`, hardcoded 10s to
`LogStats`, `commit_compacted_interval` 1s to `CommitCompacted` (`compactor.rs:531-544`). Worker:
`compactions_poll_interval` 5s **jittered `[0.5x, 1.5x]`** (`compaction_worker.rs:856`, spread defined at
`dispatcher.rs:158`). Total scheduling latency L is the sum, ~12.5s at stock, which is what the L0 headroom has
to cover.

**Q: "how can i run compactor out of taskmanager?"**
Two levels: `compactor_options.worker = null` (coordinator stays, `db/builder.rs:689`) or
`compactor_options = null` (both leave, `db/builder.rs:633`). ⚠️ Omitting `worker` does not disable it ---
`#[serde(default = "default_compaction_worker_options")]` returns `Some(...)` on purpose (`config.rs:1279-1287`).
Neither compactor nor GC is exposed to the JVM; the only sidecar is the Rust CLI. GC is also `Some` by default.

⚡ **`slatedb run-compactor`'s embedded worker writes UNCOMPRESSED SSTs.** `CompactorBuilder::build` uses
`..SsTableFormat::default()` and the builder has no compression field at all (`db/builder.rs:1216-1220`), so its
worker gets `compression_codec: None` + `min_filter_keys: 0` while this backend writes Zstd. Reads survive
(self-describing footers, S16.22) but compacted levels come out ~10x bigger. `CompactionWorkerBuilder::build`
DOES honor both (`db/builder.rs:1436`), and `run-worker` is the only CLI path that reads `Settings::load()`
(`main.rs:404-425`); `run-compactor` hardcodes defaults (`main.rs:73`). So `--no-embedded-worker` + separate
`run-worker` is mandatory, not stylistic. Nested worker options need `SlateDb.json` --- the figment `Env`
provider has no `.split()`, so `SLATEDB_` vars only reach top-level keys (`config.rs:951-960`).

⚡ **A second coordinator poisons the first DB handle.** `init_compactor` bumps `compactor_epoch`
(`manifest/store.rs:52`); the loser's next refresh returns `Fenced`; the error exits `MessageDispatcher::run`
(`dispatcher.rs:305`); `TaskMonitor::run` writes it into the shared `DbStatusManager` and cancels every token
(`dispatcher.rs:577-615`); `check_closed()` then fails every get/put from 11 sites in `db.rs`. One fenced
background task kills the subtask. Order is: disable, redeploy, then start sidecars.

⚡ **Distributed compaction is SHIPPED, not roadmap.** S7.1 and S12.6 both said RFC-only. Wrong: statuses at
`compactor_state.rs:246`, worker CAS claim at `compaction_worker.rs:331`, heartbeat-reclaim at
`compactor.rs:734`, CLI at `args.rs:205,218`. Many workers per DB is supported; many coordinators is not.

**Q: "recommendation matrix for configs and shard size across 1/10/100 MB/s x 1s/10s/1min/10min latency"**
Wrote **S8.1**. Two findings made the matrix rather than the other way round:

⚡ **`l0_sst_size_bytes` is a ceiling, never a floor.** The checkpoint barrier calls
`flushWithOptions(MEM_TABLE)`, which freezes the memtable unless it is byte-for-byte empty
(`batch_write.rs:364-375`). So every barrier mints one L0 SST per DB regardless of size, and the L0 rate is
`r/l0_sst_size_bytes + 1/checkpoint_interval`. A 1s checkpoint interval means ~1 L0 SST/s/DB at *any*
throughput. Also: the freeze check uses `estimate_encoded_size_compacted`, which explicitly does not model
compression (`format/sst.rs:1020`), so with Zstd on the real objects are much smaller than the trigger.

⚡ **Stall headroom is 4 SSTs, not 8.** `clamp_min` returns `None` below `min_compaction_sources`=4
(`size_tiered_compaction.rs:372`), and `can_dispatch` stalls at `l0_max_ssts`/`l0_max_ssts_per_key`=8
(`tracker.rs:288,292`). The gap has to absorb `p x L`. Hence `l0_max_ssts >= min_compaction_sources + p x L`,
which is what each profile's numbers satisfy.

⚡ **S9.4's "cut `max_unflushed_bytes` to 64-128 MiB" was unsafe advice.** The flush pipeline wants
`l0_flush_parallelism` (4) x `l0_sst_size_bytes` (64 MiB) = 256 MiB in flight; a 128 MiB cap fires the
`db.rs:330-400` backpressure loop (30s wait timeout, `db.rs:355`) before four flushes can be outstanding, so you
trade memory for a stall. Corrected to **384 MiB**, in S4.1, S8, S9.4 and S10.

⚡ **`max_sst_size` default is 256 MiB, not 1 GiB.** S5D took the number from a doc-comment example
(`config.rs:64`); `Default` says `256 * 1024 * 1024` (`config.rs:1268`). Corrected.

⚠️ **`scheduler_options` values must be JSON strings.** It is a `HashMap<String,String>` parsed with
`value.parse::<usize>()` (`config.rs:1111,1318`), sitting next to numeric siblings. A bad value logs a warning
and silently keeps the default (`config.rs:1320`) --- no build failure, no signal.

**Request cost, finally modeled.** Every manifest/`.compactions` read is LIST + GET + conditional GET: list the
directory and get the newest file (`slatedb-txn-obj/src/object_store.rs:347`), then read the
`gc/<name>.boundary` object with `If-None-Match` (`:160-171`, `:694`). ~7.9 req/s per *idle* DB at stock
intervals, ~12.7 at 1s polls. LIST-dominated at 12.5x GET price: ~$40/mo/DB, ~$640 at N=16. List-price estimate,
not a bill. Closes the "S3 request cost unmodeled" risk in S11 to an order-of-magnitude number.

**The cell not to build:** 100 MB/s at a 1s checkpoint interval. 16 forced flushes + 16 manifest CAS per second,
each rewriting a multi-MB manifest, on top of ~700 MB/s of compaction, plus a detached checkpoint per barrier
(`SlateDbResource.java:203`) and the coordinator's 900s pin per manifest write. Use a 10s+ interval and get
freshness from `await_durable=false` + barrier flush (S18.7) instead.

**Q: "can you also add taskmanager memory sizing to the matrix"**
Added a per-cell memory subsection to S8.1. Sizing off `max_unflushed_bytes` alone undercounts by ~450 MiB/DB,
because three terms are outside it:

⚡ **The cap excludes the active memtable.** `maybe_apply_backpressure` sums `wal_buffer.estimated_bytes()` plus
the `imm_memtable` list, with the comment "Exclude active memtable to avoid a write lock" (`db.rs:322-342`,
comment at `:326-327`). Peak resident is the cap plus one `l0_sst_size_bytes`.

⚡ **Every in-flight L0 flush holds its memtable twice, in both encodings.** `build_imm_ssts` encodes the entire
SST in memory before a byte is uploaded (`flush.rs:30-45`, `sst_builder.rs:358-405`), and each block keeps the
compressed `encoded_bytes` *and* the uncompressed `Arc<Block>` it came from (`format/sst.rs:226-233`, built at
`:286-290`). The uploader deliberately keeps that alive across retries: "Build once, retry only the upload"
(`uploader.rs:179-183`). The immutable memtable stays in `imm_memtable` until the flush lands. With
`l0_flush_parallelism`=4 and 64 MiB SSTs that is ~280 MiB the cap never sees.

⚡ **Embedded compaction read-ahead ceiling is 1 GiB per DB at stock settings.** Per-iterator read-ahead is
`bytes_to_fetch` x `max_fetch_tasks` = 8 MiB (stated at `config.rs:1214-1220`, wired at
`compactor_executor.rs:340-344`); a sorted-run source holds one SST iterator at a time
(`sorted_run_iterator.rs:78`). So 4 concurrent x 4 subcompactions x 8 sources x 8 MiB = 1024 MiB. Typical single
job over four L0 sources is ~128 MiB. Profile B's `max_compaction_sources`=16 doubles the ceiling to 2 GiB.

Net: **~2.1 GiB/DB at peak** against the 1.66 GiB the settings imply. Corrected S9.1's footprint block, S9.3's
"8 slots = 13 GiB" to 17 GiB, S9.4's recipe, S4.1's per-instance table, and S11's OOM row. Added
`compactor_options.worker.{max_concurrent_compactions,bytes_to_fetch}` to S10.

⚡ **Correction to S9.1c: the L0 flush IS write-through.** The section claimed zero `cache.insert` in the write
path. `upload_segment_sst` passes `write_cache = true` (`uploader.rs:223`) and `write_sst` under that flag inserts
every block plus the index (`tablestore.rs:393-409`); filters go in on every SST write regardless
(`:411-416`, `:443-452`). Checked against the 0.14.1 tag, not just the working tree. WAL SSTs
(`wal_buffer.rs:385`) and compaction output (`tablestore.rs:1183-1185`) pass `false`, and compaction sets
`cache_blocks: false` with the comment "don't clobber the cache" (`compactor_executor.rs:345`) --- which is where
the earlier "read-through only" reading came from. Consequence flips: a barrier flush *warms* the cache for the
keys just written and evicts that much read-path working set. A rescale clone is still cold, because the new
`DbCacheWrapper` takes a fresh `scope_id` (`db_cache/mod.rs:611`), so a shared pool holds nothing it can see.

**Q: "does slatedb use flink managed memory?"**
No. `useManagedMemory()` returns `false` (`SlateDbStateBackend.java:245`), and there is no hook that would make
`true` useful. RocksDB gets managed memory because it accepts a `WriteBufferManager` and a shared `LRUCache` built
from Flink's own segments; SlateDB's `max_unflushed_bytes` and `DbCache` are sized by its settings and allocated
by Rust. Flink can neither hand it a budget nor count what it took. Only lever is subtraction (S9.2, S9.4 step 1).

**Q: "how should we adjust flink memory section to save space for slatedb, should we reduce managed memory
fraction?" / "what is the specific memory section we should increase/adjust?"**
JVM Overhead is the section. Read Flink 2.3.0's derivation code out of the sources jar to pin down why, and
checked 1.20.3 for drift: the logic and every default below are identical in both.

Overhead is the only component that is pure subtraction --- `deriveProcessSpecWithTotalProcessMemory` takes it off
the top and hands the remainder to Flink (`ProcessMemoryUtils.java:109-121`) --- and the only off-heap-ish one that
stays out of `-XX:MaxDirectMemorySize`, since `getJvmDirectMemorySize()` is `frameworkOffHeap + taskOffHeap +
network` and overhead is not in `FlinkMemory` at all (`TaskExecutorFlinkMemory.java:127-129`). Its defaults are far
too small for a SlateDB reserve: `min 192m`, `max 1g`, `fraction 0.10`, with the 1 GiB max binding on any pod above
10 GiB. Pinning `min` = `max` makes the fraction irrelevant (`capToMinMax`, `:329-336`). Keep `process.size` at the
pod limit so Flink derives `-Xmx` and `MaxDirectMemorySize` from the real cgroup number.

16 GiB pod, 4 slots, 5.0 GiB reserve -> `jvm-overhead.{min,max} = 6g` gives Total Flink 9.75 GiB, network 0.97 GiB,
task heap 8.53 GiB, `-Xmx` 8.65 GiB, `MaxDirectMemorySize` 1.10 GiB. Profile D at 8 slots wants a 32 GiB pod and
`9g`: Total Flink 22.75 GiB, task heap 20.23 GiB, `-Xmx` 20.35 GiB.

⚡ **`managed.fraction: 0.0` on its own makes RSS worse.** It is the right setting --- nothing on this backend
consumes managed memory, so the default 0.4 reserves 5.9 GiB of a 16 GiB pod for no one --- but managed memory is
derived *before* task heap and task heap is the leftover (`TaskExecutorFlinkMemoryUtils.java:148-174`), so every
freed byte lands in heap. Stock 16 GiB pod: task heap 7.13 -> 13.03 GiB, `-Xmx` 7.25 -> 13.15 GiB. Heap is
committed and kept, because Flink emits `-Xms` equal to `-Xmx` (`ProcessMemoryUtils.java:348-349`) and sets no
`AlwaysPreTouch`. Managed memory is only an `AtomicLong` until something claims it, with segments allocated on
demand (`UnsafeMemoryBudget`, `MemoryManager.java:228-251`), so unclaimed managed memory costs no RSS at all.
Pair it with the pinned overhead or an explicit `task.heap.size`.

`task.off-heap.size` is the trap that looks correct: it counts into `MaxDirectMemorySize`
(`TaskExecutorFlinkMemory.java:128`), so it loosens a ceiling on JVM direct buffers while SlateDB allocates in Rust
where that ceiling never applied. Replaced S8.1's old `process.size: 10g` example, which stranded ~1 GiB and hid
the pod size from Flink's sanity checks. Rewrote S9.2's bullet list and S9.4 step 1.

**Q: "if slatedb uses a lot of jvm memory overhead, does it trigger gc frequently?"**
Three questions in one, and only the third is about GC. Added S9.5 for it.

The reserve is free. Caches and memtables are Rust allocations; the collector never scans them. Going from 1 GiB of
overhead to 6 GiB adds no collections because it hands the JVM nothing.

The resulting heap does set GC pace, and the two config changes above pull opposite ways. On a 16 GiB pod: stock
`-Xmx` 7.25 GiB, old `process.size: 10g` advice 4.25 GiB, pinned overhead alone 4.75 GiB, pinned overhead +
`managed.fraction: 0.0` 8.65 GiB. The recommended pair is above stock, so young GCs run no more often than now.
Table folded into S8.1.

⚡ **The real allocation rate is at the FFI boundary, per operation.** Read the 0.14.1 binding sources: every read
returning a value does `new byte[len]` and copies out of the Rust buffer (`FfiConverterByteArray.java:8-13`); every
async call allocates a `UniffiFreeingFuture` plus a handle-map entry (`UniffiAsyncHelpers.java:48-70`, `:101`); and
`pollUntilReady` allocates a fresh `CompletableFuture<Byte>` per poll round, recursing on every `POLL_WAKE`. All
short-lived, all young-gen, all scaling with reads/s and value size rather than state size. At
`max-in-flight-reads`=256 that is 256 of each per batch plus wake rounds. Levers are the in-flight count and value
size, not memory config. Writes are cleaner: `lowerIntoRustBuffer` copies into a Rust-owned buffer
(`FfiConverter.java:37-48`), off-heap.

⚠️ **Handle cleanup is phantom-reference based.** Every uniffi handle registers a `PhantomReference` against a
single daemon thread (`UniffiBackpressureCleaner.java:87-97`, thread `:27-41`), and native memory is not freed until
that queue drains. Fine for the per-subtask `Db`/`Admin`/`ObjectStore`. `DbIterator` is the risk if phase 5 creates
one per record. The binding drains 8 pending cleanups inline on each `register()` (`:46-54`), converting backlog
into caller latency instead of growth, and `clean()` is CAS-idempotent so explicit close races safely (`:100-113`).
Nothing in the backend creates an iterator yet (`SlateDbStateExecutor.java:324-335` throws).

And GC is no help against the container limit: a Full GC frees no SlateDB memory and the JVM cannot see the cgroup,
so there is no collector of last resort before `exit 137`.

---

## Final test scorecard (23 tests, all passing, laptop/MiniCluster only)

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
| `SlateDbFencingE2E` | S18.9 2nd writer fences 1st | ✅ |
| `SlateDbTtlE2E` | S18.6 TTL = lazy compaction-reclaim, not read-time | ✅ |
| `FlinkRescaleSavepointE2E` | S16.18 savepoint P2->P4->P1 + projection/union; exactly-once | ✅ |
| `FlinkRescaleCheckpointE2E` | S16.19 checkpoint P2->P4->P1; exactly-once | ✅ |
| `SlateDbSharedFoyerCacheE2E` | S16.20 shared FoyerCache, scope_id collision-safe | ✅ |
| `SlateDbDiskCacheE2E` | S16.21 object_store_cache root_folder -> 768 files | ✅ |
| `SlateDbCompressionE2E` | S16.22 Zstd 10.24x; per-SST codec; switching safe | ✅ |
| `SlateDbMetricsE2E` | S19 43 metrics / 125 series; real catalog | ✅ |
| `slatedb-jna-j11` | S17 JNA binding on JDK 11/17/25 | ✅ |

## Bugs / corrections from running (⚡)

1. **`flush()` != manifest commit** --- silent state loss; needs memtable flush (S16.2).
2. **Flink 1.20 & 2.3 run on JDK 25** --- conflict surmountable (S16.3).
3. **`withProjectionRange` physically clips** (S16.9).
4. **`fromData` drains instantly** --- need throttled sources.
5. **Java records break Kryo on JDK 25** --- use POJOs.
6. **`ObjectStore.resolve` needs empty path** + db-name to builder (S16.7).
7. **`Settings.set` takes JSON values** (S16.11).
8. **Java-22 floor removable** via Kotlin/JNA (S17). Fork costs: codegen bug + version lockstep.
9. **Space reclaim lags ~15 min** --- hardcoded 900s compactor checkpoint (S16.13).
10. **Serialization cheap; async round-trip dominates** --- ~4 us copy vs ~44 us await (S16.14).
11. **`run-compactor`'s embedded worker writes uncompressed SSTs** --- no compression field on
    `CompactorBuilder`; use `--no-embedded-worker` + `run-worker` (S7.1a).
12. **`l0_sst_size_bytes` is a ceiling, not a floor** --- every checkpoint barrier freezes the memtable, so
    short intervals mint small L0 SSTs regardless (S8.1).
13. **Stall headroom is 4 L0 SSTs, not 8** --- `min_compaction_sources`=4 is the fire threshold (S8.1).
14. **"Cut `max_unflushed_bytes` to 64-128 MiB" was wrong** --- below `l0_flush_parallelism` x
    `l0_sst_size_bytes` = 256 MiB it costs a stall. 384 MiB (S8.1/S9.4).
15. **`max_sst_size` default is 256 MiB, not 1 GiB** --- S5D read a doc-comment example (S5D).
16. **Distributed compaction is shipped, not roadmap** --- claim protocol + CLI verified (S7.1).
17. **A second compactor coordinator poisons the whole DB handle** --- fenced background task propagates
    through `DbStatusManager` to every get/put (S7.1b).
18. **`max_unflushed_bytes` is not the memory bound it looks like** --- active memtable, in-flight L0 encodes,
    and compaction read-ahead all sit outside it: ~2.1 GiB/DB peak vs 1.66 GiB budgeted (S8.1/S9.1).
19. **S9.1c's "read-through, never write-through" was wrong** --- the L0 flush passes `write_cache = true` and
    inserts blocks + index; only WAL and compaction output skip the cache (S9.1c).
20. **`managed.fraction: 0.0` alone raises RSS** --- managed memory is derived before task heap, so freeing it
    inflates the committed heap (`-Xms` == `-Xmx`), and unclaimed managed memory cost no RSS to begin with. Pin
    JVM Overhead in the same change (S8.1/S9.2).
21. **GC pressure comes from the FFI boundary, not from the native reserve** --- a `byte[]` per read, a future plus
    handle-map entry per async call, another future per poll round; the Rust-side footprint is invisible to the
    collector (S9.5).

## Still unverified (need real object storage + load)

- S8 L0 write-stall backpressure, and every cell of the S8.1 throughput x checkpoint-interval matrix
  (source-derived arithmetic; nothing run under load).
- S9/S9A memory OOM / disk contention. (GC timing verified in S16.13; memory unmeasured.) The S8.1 per-cell
  TaskManager numbers are arithmetic over source defaults --- no RSS was ever read off a running process, and the
  x1.25 fragmentation factor is still a rule of thumb. The Flink-side half of that arithmetic (Total Flink Memory,
  `-Xmx`, `MaxDirectMemorySize` per pinned overhead) is read straight from the 2.3.0/1.20.3 derivation code, but no
  TaskManager was ever started with those settings to confirm the JVM flags Flink actually emits.
- S9.5 GC behavior. The allocation sites are read off the binding sources, but no GC log was ever collected: no
  measured allocation rate in MB/s, no pause histogram, no confirmation that the per-read `byte[]` stays in young
  gen under load. The `DbIterator` phantom-reference concern is a code reading, untestable until phase 5 exists.
- S14 resharding that **changes maxParallelism**. (Fixed-maxParallelism rescale verified: S16.18, S16.19.)
- ~~Savepoint-rescale.~~ ✅ S16.18. ~~Checkpoint-only rescale.~~ ✅ S16.19.
- All S11 operational risks: S3 tail latency, format stability, fencing under real concurrency. Request cost is
  now modeled per S8.1 but never billed.
