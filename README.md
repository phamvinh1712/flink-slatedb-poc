# flink-slatedb-poc

Runnable Maven projects that verify the SlateDB-in-Flink design claims.
You need `mvn` and local JDKs. Docker is not necessary. The full design doc is in the "Design Doc" section below.

All modules **PASS** on this machine (see "Results").

## Layout

| Module | Verifies | Compiles on | Runs on |
|---|---|---|---|
| `flink-1.20-poc` | Flink **1.20**: §3 KeyGroupRange reconstruction, §0 `open(Configuration)` + RuntimeContext getters, §13.5 key-group ownership | JDK 11 | JDK 11 (also 25) |
| `flink-2.3-poc` | Flink **2.3**: §0 `open(OpenContext)`, getTaskInfo()-only, §0/§15.2 `enableAsyncState()` exists and is runtime-enforced | JDK 17 | JDK 17 (also 25) |
| `slatedb-verify` | SlateDB correctness: §12.8/§6.6 clone-from-checkpoint exactly-once, **§6.3 memtable-flush finding** | **JDK 22+** only | **JDK 22+** only |
| `flink-slatedb-e2e` | **23 mains**: real Flink `KeyedProcessFunction` + SlateDB in one JVM: clone-restore, checkpoint+failure+recovery, §6.4 rescale (savepoint §16.18 + retained-checkpoint §16.19), §13 hybrid tiering, §7 compaction, §4/§4.1/§12.7 parallel shard-per-bucket (P=4), shared foyer cache (§16.20), disk cache (§16.21), §16.22 compression, serde, TTL, fencing, metrics, §16.23 idle-shard parking, §16.24 reopen latency, §16.25 batched writes | **JDK 22+** | **JDK 22+** (Flink on JDK 25) |
| `flink-slatedb-backend` | §15.7: real `AsyncKeyedStateBackend` for Flink 2.x, all nine phases, 68 checks over 5 classes. Phase 1 (§15.7a): factory registration via `StateBackendLoader` reflection, config resolution. **Phases 2-7 (§15.7c): MiniCluster job keeps all five async state types plus TTL in SlateDB, checkpoints, cancels, restores, and rescales 2-4-2-1**, with 307-byte pointer handles, a per-subtask clone with key-group projection, a copy-and-remap path for scale-down, and `CLAIM` mode required. Phases 8-9 (§15.7d): 23 SlateDB gauges in Flink's metric group, a `settings.*` passthrough, checkpoint refresh and orphan sweep, and generation directories that fix a **region-failover bug that made every job unrecoverable from a task failure** | **JDK 22+** | **JDK 22+** |

`slatedb-verify`, `flink-slatedb-e2e`, and `flink-slatedb-backend` require **JDK 22+**. `slatedb-uniffi:0.14.1` is compiled to Java 22 (class version 66, FFM API), so a JDK 11, 17, or 21 runtime rejects it. SlateDB comes from Maven Central as a normal dependency. Every test here passes on JDK 25 (§16.3). Use JDK 25.

## Prerequisites

- Maven 3.9+
- JDKs: **11** (for 1.20), **17** (for 2.3), and **22+** (for SlateDB; tested with Temurin **25**).
  Install 25 via: `sdk install java 25.0.3-tem`
- The first build downloads Flink (~200MB) and slatedb-uniffi (~55MB fat multi-platform JAR) from Maven Central.

## Run

### 1. Flink 1.20 design checks (JDK 11)
```bash
cd flink-1.20-poc
export JAVA_HOME=~/.sdkman/candidates/java/11.0.26-tem
mvn -q compile
mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt
"$JAVA_HOME/bin/java" -cp "target/classes:$(cat cp.txt)" io.slatedb.flink.poc.FlinkKeyedStatePoc
```
(`exec:java` does NOT work for the MiniCluster job. A classloader conflict breaks it. Use plain `java`, as shown above.)

### 2. Flink 2.3 async-state checks (JDK 17)
```bash
cd flink-2.3-poc
export JAVA_HOME=~/.sdkman/candidates/java/17.0.15-tem
mvn -q compile
mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt
"$JAVA_HOME/bin/java" -cp "target/classes:$(cat cp.txt)" io.slatedb.flink.poc.Flink23AsyncStatePoc
```

### 3. SlateDB clone-restore exactly-once (JDK 22+)
The JAR contains the native library, but does not extract it for you. Extract it, then point `java.library.path` at it:
```bash
cd slatedb-verify
export JAVA_HOME=~/.sdkman/candidates/java/25.0.3-tem
mvn -q compile
mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt
# one-time: extract the native lib for your platform from the fat JAR
mkdir -p native && (cd native && unzip -oj \
  ~/.m2/repository/io/slatedb/slatedb-uniffi/0.14.1/slatedb-uniffi-0.14.1.jar \
  'darwin-aarch64/libslatedb_uniffi.dylib')   # linux: linux-x86-64/libslatedb_uniffi.so
"$JAVA_HOME/bin/java" --enable-native-access=ALL-UNNAMED -Djava.library.path=native \
  -cp "target/classes:$(cat cp.txt)" io.slatedb.flink.poc.SlateDbCloneRestoreMain
```

### Bonus: prove Flink runs on JDK 22+ (so SlateDB and Flink can share one JVM)
Both Flink projects also run on JDK 25 if you pass the module flags. This is what makes in-process SlateDB and Flink possible:
```bash
export JAVA_HOME=~/.sdkman/candidates/java/25.0.3-tem
"$JAVA_HOME/bin/java" --add-opens java.base/java.util=ALL-UNNAMED \
  --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.time=ALL-UNNAMED \
  -cp "target/classes:$(cat cp.txt)" io.slatedb.flink.poc.<MainClass>
```

## Results (verified on this machine)

⭐ **Full JDK-25 sweep (2026-07):** every test passes on **Temurin 25.0.3** with `--add-opens`. That covers Flink 1.20.1 and 2.3.0 and all the SlateDB and e2e tests. This backs §16.3: in-process SlateDB and Flink coexist in one JVM. JDK 25 works in these tests, but Flink does not support it. The 2.3 docs stop at 17 and 21.

```
flink-1.20-poc     → ALL CHECKS PASSED ✅  (Flink 1.20.1, JDK 11 and JDK 25)
flink-2.3-poc      → ALL CHECKS PASSED ✅  (Flink 2.3.0,  JDK 17 and JDK 25)
slatedb-verify     → SLATEDB CHECKS PASSED ✅ (slatedb-uniffi 0.14.1, JDK 25)
flink-slatedb-e2e  → E2E PASSED ✅  (real Flink keyed op + SlateDB + exactly-once clone-restore, JDK 25)
                     RECOVERY E2E PASSED ✅  (real Flink checkpoint + induced failure + recovery = exactly-once)
                     RESCALE E2E PASSED ✅  (§6.4 clone+scan-copy merge, downscale 3→2 & upscale 2→4)
                     HYBRID TIERING E2E PASSED ✅  (§13 RocksDB-hot + SlateDB-cold: demote/promote/hot-wins)
                     COMPACTION E2E PASSED ✅  (§7 compactor merges L0→sorted-runs, drains L0, no data loss)
                     PARALLEL SHARD-PER-BUCKET E2E PASSED ✅  (§4/§4.1/§12.7 P=4, 16 shards, shared cache, exact)
                     GC E2E PASSED ✅  (§7/§16.13 compaction orphans files; compactor 900s checkpoint pins them; GC retains, no loss)
                     LONG GC E2E PASSED ✅  (§16.13 ~17min: orphans physically deleted at t+900s; 15→4 files; no loss)
                     MARSHALLING BENCH 📊  (§16.14 serialization cheap ~4µs/16KB; async round-trip ~44µs dominates; pipeline→97k/s)
                     READ-YOUR-WRITES PASSED ✅  (§16.15 consistent reads before any flush; put/overwrite/delete/RMW/scan; visibility≠durability)
                     FLINK-SERDE PASSED ✅  (§16.16 Flink TypeSerializer ⇄ SlateDB byte[]; PojoSerializer round-trips 1000 objects + RMW)
                     MERGE/SPLIT PASSED ✅  (§16.17 RFC-0004 projection split + union merge; 600 keys intact, merged DB writable)
                     TTL PASSED ✅  (§17.6 native TTL — ⚡ FOUND: lazy compaction-reclaim, NOT read-time expiry; corrected a wrong "correction")
                     FENCING PASSED ✅  (§17.9 2nd writer fences 1st → Error.Closed{reason=FENCED} "detected newer DB client")
                     RESCALE+SAVEPOINT PASSED ✅  (§16.18 REAL Flink savepoint→P2→P4→P1 rescale fused w/ SlateDB projection+union; exactly-once, every key=9)
                     RESCALE+CHECKPOINT PASSED ✅  (§16.19 REAL Flink RETAINED-CHECKPOINT→P2→P4→P1 rescale, NO savepoint; SlateDB union/projection; exactly-once, every key=9)
                     SHARED-FOYER-CACHE PASSED ✅  (§16.20 one FoyerCache backs 4 DBs; same keys/diff values → each reads its own; scope_id collision-safe)
                     DISK-CACHE PASSED ✅  (§16.21 object_store_cache_options.root_folder from Java → 768 SST cache files on local SSD; reads correct)
                     COMPRESSION PASSED ✅  (§16.22 default OFF; Zstd shrinks SST bytes 10.24× on 'S3'; codec per-SST + self-describing → switching never breaks old files)
                     METRICS PASSED ✅  (§18 DefaultMetricsRecorder captured 43 metric names/125 series; real catalog + Flink wiring)
                     IDLE-SHARD PARK PASSED ✅  (§16.23 an idle open shard costs 8.0 req/s and a parked one costs 0; reopen safe, pin survives, refresh works with no Db open)
                     REOPEN LATENCY BENCH 📊  (§16.24 unpark p50 7.6ms local; requests per open FLAT across 2048× state, latency tracks manifest bytes)
                     BATCH WRITE BENCH ⚠️  (§16.25 batching ~14×, not awaiting durability ~1450×; 14 of 15 checks; check 7 is noise-bound, see the section)
flink-slatedb-backend → 68 CHECKS PASSED ✅ over 5 classes (§15.7: the state backend itself, JDK 25)
                     LOAD PASSED ✅  (§15.7a 23 checks: StateBackendLoader by FQCN, config resolution, 7 rejections)
                     JOB PASSED ✅  (§15.7c 12 checks: 5 async state types + TTL, checkpoint, cancel, restore)
                     RESCALE PASSED ✅  (§15.7c 14 checks: 2→4→2→1, projection + copy-and-remap, state ids remapped)
                     LIFECYCLE PASSED ✅  (§15.7d 16 checks: refreshCheckpoint + rate limit, orphan sweep, restart in place)
                     FAILOVER PASSED ✅  (§15.7d 3 checks: a task failure inside a running job; ⚡ FOUND a region-failover bug that killed every job)
```

These items are untested, because they need real infrastructure or real load. §8 and §8.1 L0 write-stall backpressure, the throughput x checkpoint-interval matrix, and the per-cell TaskManager memory arithmetic all come from reading the source, and no cell ran under load. One number out of §8.1 has since been measured: the idle request rate came back at 8.0 req/s against the 7.9 predicted (§16.23). Also untested: §9 and §9A memory OOM and disk; §14 resharding, which changes maxParallelism; and the §11 operational risks, which are S3 tail latency, cost, pre-1.0 format stability, and failover fencing. Two tests verify a real rescale on MiniCluster: a savepoint in §16.18, and a retained checkpoint in §16.19. Real S3 and multi-node scale remain.

`flink-slatedb-e2e` has multiple mains. Swap the class name in the run command:
- `FlinkSlateDbE2E`: barrier-sentinel checkpoint + clone-restore.
- `FlinkSlateDbRecoveryE2E`: real `enableCheckpointing`, a throttled replayable source, an induced failure, and recovery. It asserts that each key counted exactly 10.
- `SlateDbRescaleE2E`: §6.4 rescale merge (projection and scan-copy) across a parallelism change. It downscales 3 to 2 and upscales 2 to 4, then asserts the exact key-group partition.
- `FlinkHybridTieringE2E`: §13 hybrid tiering, with hot state in Flink `ValueState` and cold state in SlateDB. It covers demotion timers, promotion on a cold hit, and hot state winning on reads.

### Run the end-to-end test (JDK 22+)
```bash
cd flink-slatedb-e2e
export JAVA_HOME=~/.sdkman/candidates/java/25.0.3-tem
mvn -q compile
mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt
mkdir -p native && (cd native && unzip -oj \
  ~/.m2/repository/io/slatedb/slatedb-uniffi/0.14.1/slatedb-uniffi-0.14.1.jar \
  'darwin-aarch64/libslatedb_uniffi.dylib')
"$JAVA_HOME/bin/java" --enable-native-access=ALL-UNNAMED -Djava.library.path=native \
  --add-opens java.base/java.util=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED \
  --add-opens java.base/java.time=ALL-UNNAMED \
  -cp "target/classes:src/main/resources:$(cat cp.txt)" io.slatedb.flink.poc.FlinkSlateDbE2E
# → clone counts = {a=2, b=1}  (post-barrier a→3, c=1 discarded → exactly-once)
```

## Findings from running (not just reading source)

1. **§6.3: `flush()` is not enough before a checkpoint.**
   With the WAL on, `Db.flush()` is `FlushType::Wal`. It writes the WAL and stops there. It does not move the memtable to L0. A checkpoint pins the manifest, and only a **memtable** flush moves the manifest. So `flush()` followed by `createDetachedCheckpoint()` pins a manifest that does not contain the data you just wrote. **Fix:** call `flushWithOptions(FlushType.MEM_TABLE)` before you checkpoint. If you skip it, every restore loses state silently.

2. **§0: Flink 1.20 AND 2.3 both run on JDK 25.** The Java-version conflict is real. SlateDB needs the FFM API from 22 or later, and Flink supports 17 or 21. You can work around it. `--add-opens` and `--enable-native-access` both work on MiniCluster. Flink does not support this upstream, but Flink 2.x on JDK 25 has since run a shadow deployment of a stateful streaming job (§16.26 lists the image fixes it needed).

3. **§12.8 confirmed.** A clone from a checkpoint excludes the writes that came after the checkpoint, and keeps the data that came before it. Exactly-once through clone-on-restore is correct, as long as you do the memtable flush from finding 1.

4. **§5 API corrections** (confirmed with `javap`):
   - `CloneSourceSpec` is a plain data class. There is no `withCheckpoint(...)` factory.
   - `CheckpointCreateResult.id()` returns a **String**, not a UUID. `.manifestId()` returns a `long`.
   - Accessors are methods. Builder setters return void, so you cannot chain them. `AdminBuilder.build()` is synchronous.
5. **§7/§8: `Settings.set(key, valueJson)` takes JSON values.** Write numbers bare, as in `"4096"`. Write durations as quoted strings, as in `"\"200ms\""`.
6. **`ObjectStore.resolve` requires an EMPTY path.** The store is the root. Give the DB path to the builder as the db-name.

The `§` references point into the **Design Doc** section below. This file is self-contained.

---
---

# Design Doc

> The full design document follows. The PoC above checks the claims the design depends on. §16 records what the tests verified, including bugs that reading the source did not catch.



**Status:** Draft / design exploration
**Date:** 2026-07-11
**SlateDB version:** `0.14.1` (2026-07-01) with the `io.slatedb:slatedb-uniffi` Java binding. Every API signature and default here comes from the shipped source, not from RFC prose.
**Later evidence:** a keyed-state module built from this POC (SlateDB 0.17.0, Flink 2.x on JDK 25, run in a shadow deployment of a stateful streaming job) found bugs and incidents that correct parts of this doc. §16.26 lists them, and the affected sections point there.
**Target Flink:** **both 1.20 (LTS) and 2.3**. The two versions differ a lot. Read **§0 Version matrix** first.

> **Contents:** **§0 version matrix (1.20 against 2.3). Read this first.** §1-§12 hold the core design. **§13 covers hybrid tiered state, with RocksDB hot and SlateDB cold.** This doc first recommended it as the adoption path. The module built from this POC (§16.26) built and measured a RocksDB read cache in front of SlateDB with an async-lookup split, which is §13 Pattern 1, and rejected it as too complicated for its benefit. It reads SlateDB on every event instead. §12 and the individual sections mark every item that is inferred or unverified.

---

## 0. Version Matrix: Flink 1.20 vs 2.3 (read first)

This design runs on **both Flink 1.20 (LTS) and 2.3**. Several code paths branch on the version.

| Capability | Flink 1.20 | Flink 2.3 | Design impact |
|---|---|---|---|
| **Async state API** (`StateFuture`, async `ValueState`/`MapState`) | ❌ none; **synchronous only** | ✅ via `keyBy(...).enableAsyncState()`; descriptors under `org.apache.flink.api.common.state.v2`; `asyncValue()`/`asyncUpdate()`/`asyncGet()`... | On 2.3, the hot tier and the non-blocking reads can use native async state. On 1.20 they cannot. |
| **ForSt / disaggregated backend** | ❌ does not exist | ✅ available; **recommended backend for async state** ("spill to remote FS when necessary") | The "just use ForSt" alternative exists **on 2.3**. It is **not available on 1.20**. |
| **State backends** | `HashMapStateBackend`, `EmbeddedRocksDBStateBackend` | + `ForStStateBackend` | For the hot tier (§13), use RocksDB on 1.20. On 2.3, use RocksDB **or** ForSt. |
| **`getMailboxExecutor()` on `RuntimeContext`** | ❌ absent | ❌ **also absent** | Neither version gives it to `KeyedProcessFunction`. For non-blocking state on 2.3, use `enableAsyncState()`. On 1.20, write a custom operator with `AbstractStreamOperator` and `OneInputStreamOperator`. |
| **Parallelism getters** (`getNumberOfParallelSubtasks` etc.) | ✅ on `RuntimeContext` (deprecated since 1.19) **and** via `getTaskInfo()` | ❌ **removed** from `RuntimeContext`; **must** use `getTaskInfo()` | The §3 code must use `getTaskInfo()` to compile on 2.3. That call also works on 1.20. |
| **`open()` signature** | `open(Configuration)` | `open(OpenContext)` | Branch on the version, or target the common ancestor. |
| **`onTimer`/`processElement` synchronization** | ✅ guaranteed | ✅ guaranteed (verbatim, unchanged) | The §13.4 consistency argument holds on both versions. |
| **JVM required to run SlateDB in-process** | Java 22+ (SlateDB FFM floor); 1.20 stock = Java 11/17 | Java 22+; 2.3 stock = Java 17/21 | ⚠️ Both Flink versions **run on JDK 25** with `--add-opens` (verified in §16.3). Flink does not support this. Validate it under load. |

**Portability:** call `getTaskInfo()`, which works on both versions. Put `open()` and `enableAsyncState()` behind a version shim. The SlateDB-facing code in §5-§9 does not depend on the Flink version. Only the Flink-API glue in §3, §6.2, and §13.6 branches.

**"Offload RocksDB" alternatives:**
1. The Changelog State Backend (`state.backend.changelog`) works on both versions, and Flink integrates it fully. If you want faster checkpoints, recovery, or rescale, **try this first.**
2. ForSt runs on 2.3 only. If you want real disaggregated state, compare ForSt against this design first. ForSt is integrated and it is async natively.
3. This design is worth the work in three cases: you need the SlateDB engine in particular; you run on 1.20, where ForSt does not exist; or you want one design that covers both versions.

### 0.1 Decision guide: pick the path by goal and version

Read the rows from the top. The first row that matches is your answer.

| # | If your situation is... | On Flink 1.20 | On Flink 2.3 |
|---|---|---|---|
| 1 | Your problem is **slow checkpoints, recovery, or rescale**, not the fact that local disk exists | **Changelog backend** (config flag) | **Changelog backend** |
| 2 | You want **true disaggregated state**, and you accept an integrated backend | Not available. Use Changelog, upgrade to 2.3, or take path 4 | **ForSt** via `enableAsyncState()`. This is the intended answer |
| 3 | You need **exactly-once keyed state**, and you only want to **bound the RocksDB size**. Mirrored writes are acceptable | **Hybrid Pattern 1** (§13.2, write-through, SlateDB authoritative) | Pattern 1, **or** ForSt if you accept disaggregation |
| 4 | You need SlateDB's **object-store-native engine in particular**, and the cold tail is **read rarely** | **Hybrid Pattern 2** (§13), blocking cold reads, `KeyedProcessFunction` | The same, but first check whether **ForSt** is enough. It usually is |
| 5 | You need the SlateDB engine, and the cold tail is **read often**, so reads must not block | **Custom operator** with a mailbox (§13.6). This is a lot of work | **ForSt** via `enableAsyncState()`. Do not hand-roll SlateDB here |
| 6 | You need **one design that behaves the same on both versions** | DIY SlateDB (§5-§13) is the only option that is uniform across versions. ForSt runs on 2.3 only | " |

**Heuristics:**
- Try Changelog first. It is a config change, it works on both versions, and it solves the most common problem.
- On 2.3, ForSt almost always beats DIY SlateDB. The DIY path is worth it on 1.20, which has no ForSt, or when you must have the SlateDB engine.
- If cold reads must not block, use ForSt on 2.3 or a custom operator on 1.20. `KeyedProcessFunction` cannot do non-blocking state on either version.
- One design for both versions is the clearest structural win the DIY design has.

---

## 1. Purpose & Scope

This is a design for **SlateDB** as the **keyed-state store inside a Flink `KeyedProcessFunction`**, outside Flink's managed keyed-state backend. SlateDB is an LSM key-value store built on object storage.

You must write four things by hand: key-group partitioning, checkpoint-barrier coordination, rescaling, and native-memory accounting. Flink's own backends, RocksDB and ForSt, already do all four. If you put SlateDB in a ProcessFunction, you maintain that code yourself. In exchange, your state lives in object storage.

---

## 2. Motivation

### Why disaggregated state at all
Local RocksDB state causes most of the operational trouble in Flink. Checkpointing, rescaling, and recovery are all slow, because the state sits on one machine's disk. If you put the state in object storage such as S3 or GCS, any node can read it.

### Why not ForSt (Flink's native disaggregated backend)
ForSt is the built-in answer, and you should consider it first. These are the complaints against it:
- ForSt is only fast if you rewrote the operator for the Flink 2.0 async state model (`StateFuture`). Synchronous operators get no benefit.
- ForSt is a RocksDB fork attached to remote storage. It does many small random reads, which is the worst access pattern for object storage. SlateDB was built for object storage from the start.
- ForSt still uses local disk to cache the working set, so a cold read is much slower than a warm one.
- ForSt is a C++ RocksDB fork, and someone must maintain it.

**The argument for ForSt:** Flink already connects it to the checkpoint coordinator, to rescaling, and to the timer system. SlateDB has none of that, and this document is the work of connecting it. **Look at ForSt once more before you commit to this design.**

### 2.1 Architecture at a glance

SlateDB is an LSM key-value store. **All of its durable state lives in object storage.** The process holds volatile state only: memtables and caches.

```
┌────────────────────────────────────────────────────────────────────────────────────┐
│  PROCESS  (e.g. Flink TaskManager JVM)                                             │
│                                                                                    │
│  Java app ──FFM (Panama) downcalls──▶ SlateDB binding                              │
│                        │             └─▶ shared Tokio runtime (1/process, §4.1)    │
│                        ▼                                                           │
├────────────────────────────────────────────────────────────────────────────────────┤
│  Db (single writer)                                                                │
│                                                                                    │
│  WRITE PATH                              READ PATH  get(k): newest → oldest        │
│                                                                                    │
│  put/delete/merge/write                       ┌──────────────┐  (mutable)          │
│      │ (1) durability                         │   memtable   │                     │
│      ▼                                        └──────┬───────┘                     │
│  [WAL buffer] ──flush──▶ wal/*.sst                   ▼                             │
│      │ (2)              (object store)        ┌──────────────────┐                 │
│      ▼                                        │ immutable memtbls │                │
│  [memtable] ──freeze──▶ imm memtables         └──────┬───────────┘                 │
│                            │ flush (MEM_TABLE, §16.2)  │ miss                      │
│                            ▼                          ▼                            │
│                      compacted/*.sst  ◀── read ── on-disk LSM                      │
│                        (L0 SSTs)                (via block cache)                  │
│                                                                                    │
│  IN-MEMORY CACHES  (off-heap, native — NOT Flink-managed, §9):                     │
│    • block cache 512 MiB  (foyer default / moka, §9.1a) → SST blocks               │
│    • meta  cache 128 MiB  → SST indexes + BLOOM FILTERS (§5B)                      │
│                                                                                    │
│  BACKGROUND TASKS  (on the shared Tokio runtime):                                  │
│    • Memtable flusher  — imm memtable ─▶ L0 SST                                    │
│    • Compactor         — L0 SSTs ─▶ sorted runs (rewrites manifest;                │
│                          leaves orphans, pins them via 900s checkpoint)            │
│    • Garbage collector — deletes orphaned SSTs after expiry (§16.13)               │
└────────────────────────────────────────────────────────────────────────────────────┘
       │ CAS + epoch fencing → single-writer invariant (⇒ one DB per subtask)
       │  all durable state lives in object storage (nothing durable on local disk)
       ▼
╔════════════════════════════════════════════════════════════════════════════════════╗
║  OBJECT STORAGE  (S3 / GCS / Azure / file://)                                      ║
║                                                                                    ║
║  <db-root>/                                                                        ║
║    ├── wal/         00…001.sst, 00…002.sst      — write-ahead log SSTs             ║
║    ├── compacted/   <ULID>.sst, <ULID>.sst      — L0 SSTs + sorted-run SSTs        ║
║    ├── manifest/    <n>.manifest (CAS-updated)  — LSM state + checkpoints          ║
║    ├── compactions/ <n>.compactions             — compactor job state              ║
║    └── gc/          *.boundary                  — GC bookkeeping                   ║
║                                                                                    ║
║  LSM tree (described by the manifest):                                             ║
║    L0 : [sst][sst][sst]…   newest, overlapping (l0_max_ssts_per_key=8 →            ║
║                            write backpressure when exceeded, §8)                   ║
║    SR1: [──── sorted run ────]         compacted, non-overlapping                  ║
║    SR2: [──────── sorted run ────────]    ↑ compaction merges L0 → SR              ║
║    …    (size-tiered; older/larger runs toward the bottom)                         ║
╚════════════════════════════════════════════════════════════════════════════════════╝

OPTIONAL (off by default): object-store disk cache → local NVMe (caches SST
                           parts, §9A) — the ONLY path that touches local disk.
```

**How to read the diagram:**
- Write path: the WAL buffer gives durability, then the value goes to the memtable. A full memtable freezes, and the flusher writes it out as an L0 SST.
- Read path: newest to oldest, so memtable, then immutable memtables, then L0, then the sorted runs. The first hit wins. Bloom filters (§5B) skip the SSTs that cannot hold the key.
- The split runs along the process boundary. Everything durable is in object storage. The process holds the memtables and the caches, and a crash loses both. They are off-heap, which is the §9 OOM risk. Nothing touches local disk unless you turn on the disk cache.
- Compaction deletes nothing. The compactor rewrites the manifest and leaves the old SSTs orphaned. GC deletes them after the 900s checkpoint expires (§16.13).
- CAS and epoch fencing on the manifest give a single writer, so you get **one DB per subtask** (§4).

---

## 3. Background: Flink Keyed State & Rescaling Model

This design reproduces the Flink model on top of SlateDB.

- **Key groups** split the key space. Their count is `maxParallelism`, which you set when the job starts and cannot change later.
  `keyGroup = murmurHash(key.hashCode()) % maxParallelism`
- Each subtask owns **one contiguous `KeyGroupRange`**, for example `[0,341]`.
- Rescaling reassigns the key-group ranges. One new subtask can get a range that covers parts of several old subtasks.

### `KeyGroupRange` is NOT exposed to ProcessFunction, so reconstruct it
`KeyGroupRange` lives in `org.apache.flink.runtime.state`, outside the DataStream API. Reconstruct it from `RuntimeContext`:

```java
// Use getTaskInfo() — REQUIRED on 2.3 (direct getters removed), works on 1.20 too. Portable across both.
TaskInfo ti = getRuntimeContext().getTaskInfo();
int maxParallelism = ti.getMaxNumberOfParallelSubtasks();   // == number of key groups
int parallelism    = ti.getNumberOfParallelSubtasks();
int subtaskIndex   = ti.getIndexOfThisSubtask();

KeyGroupRange range = KeyGroupRangeAssignment
    .computeKeyGroupRangeForOperatorIndex(maxParallelism, parallelism, subtaskIndex);

int kg = KeyGroupRangeAssignment.assignToKeyGroup(key, maxParallelism);
```

> ⚠️ `KeyGroupRangeAssignment` is internal to `flink-runtime` and carries no `@Public` guarantee. Use `open(Configuration)` on 1.20 and `open(OpenContext)` on 2.3. Flink 2.3 removed the parallelism getters from `RuntimeContext`, so call `getTaskInfo()` to compile on both versions.

---

## 4. Physical Layout Decision (the most important architectural choice)

There are three ways to map SlateDB instances onto Flink subtasks:

| Layout | Rescale cost | Per-subtask steady-state overhead | Trade-off |
|---|---|---|---|
| **Shard-per-bucket** (fixed N shards, each one a contiguous bucket of key groups, one SlateDB per shard) | **almost no byte movement**, because rescale only reassigns ownership | **`N/P` instances per subtask** (see §4.1) | Rescale copies nothing, and no shard is ever split across subtasks. But the per-subtask cost multiplies by N/P. It is not fixed and small |
| **One-DB-per-subtask** (RocksDB-style) | near-zero for the base, which is a clone. Scan-copy for the rest | **exactly 1 instance per subtask, the lowest** | The fewest instances, so the lowest steady-state overhead. You pay at rescale with a scan-copy on downscale, through a merge loop you write yourself |
| **One shared DB** (prefix by key group) | almost zero | n/a | ❌ **Does not work.** SlateDB accepts one writer, enforced by manifest epoch fencing, so the subtasks cannot all write to one DB |

### 4.1 Per-subtask instance count is N/P

Shard-per-bucket gives you a fixed total of N databases. **Each subtask runs `N/P` of them.** N must be at least your highest intended parallelism, so a low P makes N/P large. With **N=512 and P=8, each subtask runs 64 instances.**

**What N/P instances share, and what they do not:**

| Resource | Shared? | Consequence |
|---|---|---|
| **Tokio runtime** | ✅ **process-wide** (`static OnceLock<Runtime>`, tune via `SLATEDB_UNIFFI_RUNTIME_THREADS`) | Many instances do not create many threads. The runtime does compete with the Flink task threads for CPU. |
| **Block/meta cache (`DbCache`)** | ✅ **shareable, and it keeps the DBs apart**: `Arc<dyn DbCache>`. Build one, pass it to every `withDbCache(...)` | This reduces the §9 cache multiplier to one shared pool. `CachedKey.scope_id` scopes the keys per DB (§12.7). |
| **Object-store disk cache** | ✅ shareable through the same `root_folder` | This reduces the §9A disk multiplier the same way. |
| **`max_unflushed_bytes` buffers** | ❌ **per-instance** | The largest memory cost: **N/P x 1 GiB by default**. Cut it to 384 MiB (§8.1). Do not go lower unless you also lower `l0_sst_size_bytes`. |
| **Active memtable and in-flight L0 encodes** | ❌ **per-instance** | About 344 MiB per DB that `max_unflushed_bytes` does not count (§8.1, §9.1). |
| **Embedded compactor** | ❌ **per-instance** | N/P compactors per subtask. Each one polls the manifest every 5s, which is **N GETs every 5s across the job**. Move this to a sidecar. |
| **Object-store connections** | ❌ per-instance | N/P connection pools. |

**What this does to Flink.** All three grow with N/P, and you can tune all three:
1. CPU: N/P compactors compete with the task threads. Cap them with `SLATEDB_UNIFFI_RUNTIME_THREADS` and `max_concurrent_compactions`.
2. S3 requests: N manifest polls every 5s, plus the GETs and PUTs from N compactors. This grows with N, not with P.
3. Memory: N/P times `max_unflushed_bytes`. A shared cache lowers that part.

### 4.2 Recommendation: pick by where you want to pay

You are trading steady-state overhead, which grows with N/P, against rescale cost:

- Set N close to your usual P, so that N/P is 2 or 3. Then rescale copies nothing and the overhead stays small. This is the best choice for most jobs. Do not set a huge N to be safe.
- If N is much larger than P, the rescale saving is real, but the per-subtask overhead gets large. That overhead is N/P unflushed buffers plus N/P compactors. Choose this only if you rescale often and you apply every fix below.
- One-DB-per-subtask has the lowest steady-state overhead, because there is exactly one instance. It pays at rescale with a scan-copy. Choose this if you rescale rarely and N/P would be large.

**Five ways to cut the cost of many shards:** (1) share one `DbCache` across the shards, which is safe (§12.7). (2) Cap `SLATEDB_UNIFFI_RUNTIME_THREADS`. (3) Cut `max_unflushed_bytes` to 384 MiB (§8.1). (4) Move compaction to a sidecar (§7.1a). (5) Close the shards nobody is writing to, and reopen them on demand. An idle open shard costs 8.0 object-store requests a second and a parked one costs nothing; reopening is p50 7.6 ms locally and about what 12.5 s of idle polling costs (§16.23, §16.24). This state backend does not do it, because Flink gives one keyed subtask one database.

---

## 5. Verified SlateDB API Surface

### 5.1 Java binding basics
- Maven: `io.slatedb:slatedb-uniffi`; package `io.slatedb.uniffi`.
- UniFFI generates the binding. Async Rust methods appear in Java as **`CompletableFuture`**. There is no JNI.
- Handles are `AutoCloseable`. Use try-with-resources so the native destructor runs.
- ⚠️ **Pass your own `Executor`** (found in the shadow deployment, 0.17.0). Without one, the binding polls and completes every future on `ForkJoinPool.commonPool()`. That pool has CPUs − 1 threads (one thread on a 2-CPU TaskManager) and is shared by every slot and by any other code in the JVM. Continuations chained on the futures run there too, so one busy subtask delays the reads and writes of the others, and anything that blocks the common pool stops SlateDB. With the common pool blocked, a 2-slot MiniCluster job completed 0 of 100 records. The module passes one dedicated `ForkJoinPool` with `max(2, CPUs)` threads per JVM to every native call.
- **The JAR bundles natives for six platforms but never extracts them.** The binding calls `System.load` on the path in `-Duniffi.component.slatedb.libraryOverride`, or else `System.loadLibrary("slatedb_uniffi")`, which needs `java.library.path`. With neither, the first open fails with `UnsatisfiedLinkError`. Images pre-extract the file (for example `/opt/slatedb/libslatedb_uniffi.so`) and set the override.
- The linux natives (0.16.0 and 0.17.0) link against **glibc 2.34+**. On an older host, such as an Ubuntu 20.04 CI runner, loading fails with `GLIBC_2.34 not found`.
- **Only one classloader can load the native.** On Flink, put the binding (and `protobuf-java` if state values are protobuf) in `/opt/flink/lib` and do not shade them into the job JAR. Flink loads the job JAR child-first, so a second copy loads beside the image's copy. The native then cannot load a second time, and shared classes fail with `LinkageError` (a job that shaded one such library failed at submit this way).

### 5.2 `Db` methods (all async, returning `CompletableFuture`, unless noted)

| Java method | Returns | Notes |
|---|---|---|
| `get(byte[])` | `CompletableFuture<byte[]>` | **null if absent** |
| `put(byte[],byte[])` | `CompletableFuture<WriteHandle>` | **not `Void`** |
| `delete(byte[])` | `CompletableFuture<WriteHandle>` | single-key only |
| `merge(byte[],byte[])` | `CompletableFuture<WriteHandle>` | ✅ the merge operator. An associative read-modify-write with no race |
| `write(WriteBatch)` | `CompletableFuture<WriteHandle>` | batch |
| `scan(KeyRange)` | `CompletableFuture<DbIterator>` | takes a `KeyRange` object |
| `scanPrefix(byte[],KeyRange)` | `CompletableFuture<DbIterator>` | a prefix and a sub-range |
| `flush()` | `CompletableFuture<Void>` | |
| `begin(IsolationLevel)` | `CompletableFuture<DbTransaction>` | ✅ transactions, with SSI |
| `snapshot()` | `CompletableFuture<DbSnapshot>` | |
| `shutdown()` | `CompletableFuture<Void>` | **the graceful close.** `close` belongs to the AutoCloseable destructor |
| `status()` | `DbStatus` | **synchronous.** This is the only method that is not async |

### 5.3 Checkpoint and clone live on `Admin`, not on `Db`

- **Checkpoint:** `admin.createDetachedCheckpoint(CheckpointOptions)` returns `CompletableFuture<CheckpointCreateResult>`. Detached means the checkpoint outlives the `Db` handle. `Admin` has 13 methods in all (`javap io.slatedb.uniffi.AdminInterface`, 0.14.1): `createCloneBuilderFromSource`, `createDetachedCheckpoint`, `deleteCheckpoint`, `getSequenceForTimestamp`, `getTimestampForSequence`, `listCheckpoints`, `listCompactions`, `listManifests`, `readCompaction`, `readCompactions`, `readCompactorStateView`, `readManifest`, `refreshCheckpoint`. ⚡ There is no GC method on it; see §6.5.
- **Clone** (shallow, shares SSTs):
  ```java
  CloneSourceSpec src = CloneSourceSpec.withCheckpoint(parentPath, cpId); // cpId is a String
  CloneBuilder cb = admin.createCloneBuilderFromSource(src);   // SYNC
  cb.withClonePath(newPath);        // setters return void (NOT chainable)
  cb.withObjectStore(store);
  await(cb.build());                // async → CompletableFuture<Void>
  ```
  A clone is a **shallow copy**. The new manifest points at the same SSTs. The clone reads the parent's SSTs and pins them through the checkpoint, so GC must respect those references. Repeated clones build a chain (§6.5).

### 5.4 Builders are NOT fluent
Setters return `void` and throw on error. They do not return `this`. Write each call as a separate statement.

| Builder | Constructor | `build()` |
|---|---|---|
| `DbBuilder` | `new(path, store)` sync | **async** -> `CompletableFuture<Db>` |
| `AdminBuilder` | `new(path, store)` sync | **sync** -> `Admin`. There is no future here |
| `DbReaderBuilder` | sync | async |
| `CloneBuilder` | **no public ctor**, only via `admin.createCloneBuilderFromSource(spec)` | async -> `Void` |

`DbBuilder` methods: `withSettings(Settings)`, `withWalObjectStore`, `withDbCache(DbCache)`, `withDbCacheDisabled()`, `withMergeOperator`, `withFilterPolicies`, `withSstBlockSize`, `withSegmentExtractor`, `withMetricsRecorder`, `withSeed`.

### 5.5 ❌ What does NOT exist
- **Range delete:** 0.14.1 does not have it. You must clip key groups logically on rescale (§6.4).
- `Db.create_checkpoint`: Rust only. The binding does not export it. Use `Admin.createDetachedCheckpoint`.
- `with_compaction_runtime`: Rust only. The Java `DbBuilder` does not have it.
- The `CheckpointScope` enum: Rust only. Java does not need it.

### 5A. Supporting types (all present in the binding)

| Type | uniffi kind | Java usage | Verified |
|---|---|---|---|
| `WriteBatch` | Object | `new()`, plus `put/delete/merge(+WithOptions)`. **Once you submit it, you cannot reuse it** | `write_batch.rs` |
| `DbIterator` | Object | `next()` returns `CompletableFuture<KeyValue>`, and **null means the end**. `seek()` too. Both are async | `iterator.rs` |
| `KeyValue` | Record | `.key` (`byte[]`), `.value` (`byte[]`), **`.seq`, `.createTs`, `.expireTs`** | `types.rs` |
| `DbReader` + `DbReaderBuilder` | Object | `new(path, store)` is sync. Then `withCheckpointId(String)`, and `build()` is async and returns a `DbReader`. It has read-only `get` and `scan` families | `builder.rs`, `db_reader.rs` |
| `CheckpointOptions` | Record | the fields `lifetimeMs`, `source`, and `name`. All three can be null | `config.rs` |
| `CheckpointCreateResult` | Record | **`.id` is a `String`**, not a `UUID`. `.manifestId` is a `long` | `types.rs` |
| `KeyRange` | Record | `start` and `end` as `byte[]` bounds, plus the inclusivity flags (§14.5) | `types.rs` |
| `CloneSourceSpec` | ⚠️ `createCloneBuilderFromSource` takes it. Nobody has captured the exact Java shape yet (§12.1) | | `types.rs` |

In Java, checkpoint ids are `String` everywhere. Rust uses `Uuid` internally and parses the string at the boundary. Where this doc writes `UUID cpId`, the Java type is `String`.

The rescale read path works. `DbReaderBuilder.withCheckpointId(cpId)`, then `DbReader.scan(range)`, then `DbIterator.next()` drive the §6.4 merge loop.

### 5B. Bloom filters (default-on, tunable, exposed in Java)

SlateDB writes one bloom filter per SST. They do the same job as RocksDB's: when a key is certainly absent, skip the SST's data blocks. On object storage that skips a whole S3 GET.

| Aspect | Value | Note |
|---|---|---|
| Default | **ON** | An SST gets a filter when it holds at least `min_filter_keys` keys, which is 1000. Smaller SSTs get no filter. |
| Sizing | **10 bits/key** default | The same as RocksDB. The memory sits in the **128 MiB meta cache** (§9), off-heap. |
| Java control | `DbBuilder.withFilterPolicies(List<FilterPolicy>)` | Change the bits per key, or turn filters off. The reader's `min_filter_keys` must match the writer's. |
| Prefix filters | `PrefixExtractor` (bound) | This turns on prefix-bloom mode. It helps `scan_prefix` when the key starts with the key-group bytes (§6.1). |

**Why the filters matter more here than in RocksDB.** A RocksDB filter saves a local disk read, which costs microseconds. A SlateDB filter saves an **object-store round trip**, which costs milliseconds and a request charge. SlateDB caches the filters in the meta cache (§9), the same way RocksDB pins its filter blocks.

### 5C. On-disk file formats

This is what SlateDB writes to object storage, in SST format v2 and manifest format v2. It helps with debugging, with sizing (§9A), and with reasoning about checkpoints and clones (§6.6).

**There are five kinds of file. All are written once, so all are immutable and CAS-ordered:**

```
<db-root>/
├── wal/          00000000000000000001.sst   ← WAL SSTs             (zero-padded u64 id)
├── compacted/    01J79C21YKR31J2BS1EFXJZ7MR.sst  ← L0 + sorted-run SSTs (ULID id)
├── manifest/     00000000000000000002.manifest   ← LSM state snapshots  (zero-padded u64; highest id = current)
├── compactions/  00000000000000000005.compactions ← compactor job state (zero-padded u64)
└── gc/           manifest.boundary  compactions.boundary  ← GC low-water marks (bare integer)
```

#### SST files (`wal/*.sst` and `compacted/*.sst`)

Both use the same binary format. The `sst_type` field tells them apart, as Wal or Compacted. An SST holds sorted **data blocks** and then a **footer**:

```
╔════════════════════════════════════════════════════════════════════════════════╗
║  SST FILE                                                                        ║
║  ┌─────────── DATA BLOCKS (sorted by key) ───────────┐                           ║
║  │ Block0 [rows…][restarts:u16…][num_restarts:u16] +CRC32 │  ~4 KiB target each  ║
║  │ Block1 …                                           +CRC32                     ║
║  │ …                                                                             ║
║  ├──────────────────────── FOOTER ───────────────────────┤                       ║
║  │ FILTER block   composite bloom filter(s)          +CRC32  (omitted if <1000 keys)║
║  │ INDEX  block   [BlockMeta{offset, first_key}…]    +CRC32                       ║
║  │ STATS  block   SstStats{puts,deletes,merges,sizes}+CRC32                       ║
║  │ SsTableInfo    flatbuffer: {first_entry,last_entry, index/filter/stats         ║
║  │                offset+len, compression, sst_type, filter_format}              ║
║  │ meta_offset:u64  version:u16   ← fixed 10-byte tail (read first, backwards)    ║
║  └───────────────────────────────────────────────────────┘                       ║
╚════════════════════════════════════════════════════════════════════════════════╝

Read: last 10 B → version+meta_offset → SsTableInfo → points at index/filter/stats.
get(k): bloom filter rules k out, else index binary-searches first_keys → ONE block.
```

The V2 data block is prefix-compressed. Every 16 entries there is a restart point that stores a full key, which makes binary search possible. The entries in between delta-encode against the previous key.

This is the per-row layout. It carries MVCC, tombstones, and TTL:

```
┌────────┬──────────┬───────────┬────────────┬───────┬──────┬───────┬────────────┬────────────┐
│ shared │ unshared │ value_len │ key_suffix │ value │ seq  │ flags │ [expire_ts]│ [create_ts]│
│ varint │ varint   │ varint    │ var        │ var   │ u64  │ u8    │ i64        │ i64        │
└────────┴──────────┴───────────┴────────────┴───────┴──────┴───────┴────────────┴────────────┘
  shared = bytes in common w/ previous key (0 at a restart point)
  value  = OMITTED for tombstones (value_len=0)
  seq    = MVCC sequence number      flags = TOMBSTONE 0x1 | HAS_EXPIRE_TS 0x2 | HAS_CREATE_TS 0x4 | MERGE_OPERAND
```

This is why `KeyValue` exposes `.seq()`, `.createTs()`, and `.expireTs()`. They come straight off the wire. WAL SSTs use the same layout, with two differences: `sst_type=Wal`, and `first_entry` holds a sequence number instead of a key.

#### Manifest (`manifest/<u64>.manifest`), the root of truth

The LSM tree lives in the manifest, not in the SSTs. Every state change writes a new manifest through CAS. The highest id is the current state.

```
[version:u16 BE = 2] + flatbuffer ManifestV2 {
   manifest_id
   writer_epoch, compactor_epoch      ← single-writer FENCING tokens
   initialized                        ← clone-bootstrap flag
   ssts:       [CompactedSsTableV2]   ← id → SST references
   l0:         [CompactedSsTableView] ← overlapping, newest-first
   compacted:  [SortedRunV2]          ← non-overlapping sorted runs  }  the LSM tree
   segments:   [Segment]              ← optional (RFC-0024)
   checkpoints:[Checkpoint{id, manifest_id, expire_time_s, create_time_s}]
                                      ← incl. the 900s compactor checkpoints (§16.13)
   replay_after_wal_id, wal_id_last_seen   ← WAL-replay start on recovery
   last_l0_seq, last_l0_clock_tick, recent_snapshot_min_seq, sequence_tracker
   external_dbs:[ExternalDb]          ← clone lineage (the exactly-once restore path, §6.6)
}
```

`writer_epoch` and `compactor_epoch` are the fencing tokens that enforce the single writer.

#### Compactions (`compactions/<u64>.compactions`), the compactor's work state

This file is separate from the manifest, so that tracking in-flight jobs does not rewrite the manifest.

```
[version:u16 BE] + flatbuffer CompactionsV1 {
   compactor_epoch : u64              ← fencing token
   recent_compactions : [Compaction{
       id : ULID                      ← start time drives the GC low-watermark (§16.13)
       spec : Tiered/DrainSegment     ← inputs (L0 view ids, sorted-run ids)
       status : Submitted|Scheduled|Running|Compacted|Completed|Failed
       output_ssts : [CompactedSsTable]
       worker : {worker_id, last_heartbeat_ms} }]
}
```

#### GC boundary files (`gc/manifest.boundary`, `gc/compactions.boundary`)

Each file holds one increasing integer: the id below which GC has deleted the manifest or compactions files. A fresh DB has neither file until the first GC pass runs.

**The pattern behind all five kinds.** Every file is written once and never changed, and its name is an increasing number or a ULID. State moves forward when SlateDB writes a new file and CAS-updates the manifest to point at it. Checkpoints (§6.6), clone-restore (§16.6), and GC (§16.13) all depend on the files never changing.

### 5D. Size limits on one instance

There is no explicit total-size limit, no `MAX_DB_SIZE`, and no cap on the SST count. Your capacity is the object store's capacity, plus a few wire-format limits on individual items.

**Hard limits (wire format):**

| Item | Max | Source |
|---|---|---|
| **Key size** | **65,535 bytes** (`u16`), and it must not be empty | binding `db.rs` |
| **Value size** | **~4 GiB** (`u32::MAX`) | binding `db.rs` |
| **Single data block** | **64 KiB** | The restart offsets inside a block are `u16` (`block_v2.rs`). This is why `SstBlockSize` (§5C) stops at 64 KiB |
| **Items per collection crossing FFI** | `i32::MAX` (~2.1 B) | A UniFFI `Vec` length is an `i32`. This caps one call, not the DB |

**The format caps none of these:** total DB size, key count, or SST count. One instance can hold terabytes or petabytes, as far as the bucket allows.

The real limit is the MANIFEST. It lists every live SST, SlateDB reads it on every open, and every state change rewrites it in full through CAS. Millions of SSTs make a large manifest. **Compaction is what keeps the manifest small**, because it merges small SSTs into fewer sorted runs. So the question is not how big the DB can get. The question is whether compaction can keep up with your writes.

**The per-file sizing defaults, all tunable:** `l0_sst_size_bytes` is 64 MiB. `max_sst_size` is **256 MiB** (`config.rs:1268`). The 1 GiB figure that used to sit here came from a doc-comment example at `config.rs:64`, not from `Default`. `max_unflushed_bytes` is 1 GiB.

**For Flink keyed state**, you will never come near the 4 GiB value limit or the 64 KiB key limit. Two things cap the per-subtask DB size: your S3 quota, and whether compaction keeps up. §8.1 converts that into per-shard numbers. ⚠️ Nobody has load-tested this at multiple terabytes or at millions of SSTs (§11).

---

### 5E. WAL design & recovery

The WAL makes a write survive a crash before the larger memtable-to-L0 flush happens. Writes go into a buffer in arrival order. SlateDB flushes that buffer to object storage as SST files. On recovery, it replays them from a watermark in the manifest, and the sequence numbers let it drop the duplicates.

```
  WAL = DURABILITY log. Decoupled from the memtable→L0 flush: they advance independently
  (this decoupling is the §16.2 flush trap). WAL reuses the SST format on disk.

┌──────────────────────────────────────────────────────────────────────────────────────┐
│  WRITE:  put/write(batch)  applied ATOMICALLY to BOTH ─────────────                  │
│    • WAL buffer  (log-ordered by seq — the durability record)                        │
│    • memtable    (key-sorted — the queryable index)                                  │
└──────────────────────────────────────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────────────────────────────────────┐
│  IN MEMORY: WalBufferManager                                                         │
│    current_wal  ──freeze──►  [imm wal][imm wal]…   (queue pending flush)             │
│    flush triggers:  max_wal_size  |  flush_interval=100ms  |  explicit flush()       │
├──────────────────────────────────────────────────────────────────────────────────────┤
│  ON OBJECT STORE:  wal/00000000000000000042.sst   (SST format, sst_type=Wal,         │
│                     first_entry = a SEQ NUMBER not a key; monotonic ids)             │
│     → can live on a SEPARATE fast store (withWalObjectStore, §17.8: S3 Express)      │
└──────────────────────────────────────────────────────────────────────────────────────┘
        │ periodic 100ms flush = the group-commit await_durable=true waits on (~1ms/write)
        ▼
   ═══ WAL and memtable→L0 are DECOUPLED ═══
   • WAL flushes often (durability);  memtable flushes to L0 only when full (64MiB)
   • on L0 flush, manifest records replay_after_wal_id = WAL id now covered by that L0
   • ⚡ so WAL-durable ≠ manifest-captured → a CHECKPOINT needs flushWithOptions(MemTable) (§16.2)

┌──────────────────────────────────────────────────────────────────────────────────────┐
│  RECOVERY (replay_wal): rebuild memtable from UNFLUSHED WAL only                     │
│    replay range = [ replay_after_wal_id + 1 .. newest wal id ]   (bounded, not all)  │
│    skip entries with seq < last_l0_seq   (already in L0 → idempotent replay)         │
│    read WAL SSTs ascending → refill memtables → re-freeze at l0_sst_size             │
│    missing WAL SST mid-replay + writer_epoch bumped → Fenced (§17.9 zombie writer)   │
└──────────────────────────────────────────────────────────────────────────────────────┘

  Optional: wal_enabled=false → writes skip the WAL, durable only at L0 flush. Faster;
  loses sub-flush durability. Valid for Flink (barrier memtable-flush is the true point).
```

For Flink, leave the WAL off. `wal_enabled=false` is the better default, because Flink's exactly-once guarantee does not need every single write to be durable. Durability matters at one point: the memtable flush at the checkpoint barrier (§6.3/§16.2). Flink replays the source and writes anything lost before that barrier again (§17.7). So the WAL repeats work that Flink's replay already does, and it costs you about 1ms of group-commit latency per write plus the extra S3 writes.

**Keep the WAL ON in two cases:** you read from SlateDB between checkpoints and cannot process a record twice, or you use CDC and `WalReader` (§17.10). If you keep it on, point `withWalObjectStore` at a fast store (§17.8).

⚠️ The checkpoint still needs `flushWithOptions(MemTable)` either way (§16.2). That is a memtable flush. It has nothing to do with `wal_enabled`.

---

## 6. Detailed Design: Keyed State Integration

### 6.1 Key encoding
SlateDB has **no column families**, unlike RocksDB. Put every state into one keyspace. **The key group must come first in the key**, so that range operations work on the sorted order:

```
[ keyGroup (1–2 bytes) ][ stateId ][ serialized key ][ namespace ]
   ^ leading, enables       ^ which ValueState/MapState/…
     contiguous key-group
     scans
```
Set `keyGroupPrefixBytes` to 1 when `maxParallelism <= 128`, and to 2 otherwise. This is what Flink does. The LSM keeps the keys sorted, so a *range* of key groups is one unbroken byte range. Flink relies on the same property to rescale.

What the module (§16.26) settled on:
- Value state: `keyGroup (2 bytes, big-endian) | stateId (1 byte) | key`. Always 2 key-group bytes, so the layout does not depend on `maxParallelism`.
- Map state: `keyGroup | stateId | keyLen (2 bytes, unsigned) | key | mapKey`. The length prefix stops a prefix scan for `"a"` from matching the entries of `"ab"`. SlateDB's docs suggest a NUL delimiter instead, which breaks when a key contains NUL, and real pipeline keys can.
- Map keys must serialize canonically. Protobuf serialization is not canonical, so a protobuf message as a map key can miss on lookup. The module accepts String map keys only.
- A state's kind (value or map) is part of the on-disk format. Switching a state from one kind to the other under the same name restores fine and then misses on every read.
- Each state gets its own database under `<db-path-prefix>/<stateName>`, rather than one keyspace for all states.

### 6.1a Value serialization: reuse Flink's `TypeSerializer` (✅ verified, `FlinkSerdeSlateDbE2E`)

SlateDB stores `byte[]` and no type information, the same as RocksDB. Serialize the way Flink's RocksDB backend does. Get a `TypeSerializer<T>` from `TypeInformation`, then encode with `DataOutputSerializer` and `DataInputDeserializer`. Do not write your own.

```java
TypeSerializer<T> ser = TypeInformation.of(MyPojo.class).createSerializer(execConfig);
// reuse buffers per operator (single-threaded per subtask) — no per-call alloc
DataOutputSerializer out = new DataOutputSerializer(64);
DataInputDeserializer in  = new DataInputDeserializer();
byte[] toBytes(T v)  { out.clear(); ser.serialize(v, out); return out.getCopyOfBuffer(); }  // → db.put
T fromBytes(byte[] b){ in.setBuffer(b, 0, b.length); return ser.deserialize(in); }           // ← db.get
```

`FlinkSerdeSlateDbE2E` verified this with a 1000-key POJO round trip that includes a read-modify-write. Four cautions:
- Use POJOs with a no-arg constructor. Do not use Java `record`s, because Kryo cannot serialize a record on JDK 16 or later.
- Use mutable collections for collection fields, so `ArrayList` rather than `List.of(...)`.
- Schema evolution costs you work. SlateDB is not connected to `TypeSerializerSnapshot`, so you must version your own schema. This is part of the §15 integration work.
- Flink serializers do not preserve byte order. That is fine for `get` and `put`. Be careful if you `scan` and expect the values in order.

**Deserialization on hot reads.** The block cache (§9) holds SST blocks, which are bytes rather than Java objects. So even a cache hit costs one FFI copy and one deserialize. That comes to a few microseconds (§16.14), and the block cache has already saved you the expensive part, which is a 1-10 ms S3 read. **Use SlateDB's block cache.** Add a small on-heap object cache only when a profiler shows that deserialization is hot. If you add one, shrink the block cache (§9.1a), so you do not cache the same data twice.

### 6.2 Write and read path, and the sync-to-async boundary
The boundary is where SlateDB's `CompletableFuture` objects meet Flink's one-thread-per-subtask model. There are two shapes:

| What the operator does | Use | Why |
|---|---|---|
| Read-modify-write keyed aggregation, timers, per-key correctness | **`KeyedProcessFunction`**, blocking | One thread per key, so nothing can race |
| Lookups, enrichment, or writes that are **safe to repeat or independent of order** | **`RichAsyncFunction` with `AsyncDataStream`** | It does not block, so throughput is much higher |

**The blocking `KeyedProcessFunction`. Use this when SlateDB is your keyed state:**
```java
byte[] cur = await(db.get(k));    // BLOCKS ms-scale remote read
byte[] nxt = update(cur, e);
await(db.put(k, nxt));            // safe: single-threaded per key
```
Read-modify-write is correct here, because a subtask handles one element at a time. The cost is throughput. Get the throughput back three ways: an in-memory write-back cache for the hot keys, a `WriteBatch` to group the writes, and a flush at the barrier.

**You can always read what you just wrote** (⚡ verified, §16.15). A write lands in the memtable at once, and reads walk from newest to oldest, so they find that write before anything older. **Visibility and durability are separate.** The same instance can read a write immediately, even a write made with `await_durable=false`. So the write-back cache is there for speed. Correctness does not need it.

**`RichAsyncFunction`** keeps N requests in flight, and that is where the throughput comes from. **But two in-flight updates to one key can interleave, and inside it you get no timers and no Flink keyed state.**
- ✅ Use it for read-through lookups.
- ⚠️ **Blind writes to one key are not safe either, unless each write waits for the previous write to that key.** Under write backpressure (unflushed bytes above `max_unflushed_bytes`, §8), SlateDB can apply concurrent unawaited writes to one key out of order, with no error. In the module, 1,000 unawaited puts to one key ended with 686, 211, 113 or 494 instead of 999. The fix there is to send a put, delete, merge or batch for a key only after the previous write to that key completes. Writes to different keys do not wait for each other, and code that awaits or chains each write was never affected.
- ❌ **Do not use it for read-modify-write**, unless the operation is independent of order. Use **`db.merge`**, described below, which removes the race.
- ⚠️ **Flink's `AsyncWaitOperator` breaks rescale for keyed state.** It stores in-flight records as round-robin operator state with no key-group information, so after a rescale a subtask can replay a record whose key group it does not own. The module forks the operator and drains the queue in `prepareSnapshotPreBarrier`, so a checkpoint never carries in-flight records.

**There is a third path that is correct and does not block.** Call `db.get()`, run the continuation on the `MailboxExecutor`, and drain the mailbox before `snapshotState`. ⚠️ On 1.20 this needs a **custom operator**, built from `AbstractStreamOperator` and `OneInputStreamOperator`, because `KeyedProcessFunction` has no `getMailboxExecutor()` (§0).

**Read-modify-write without the race.** Use `db.merge(k, operand)` when the operation does not care about order, or use a `db.begin(IsolationLevel)` transaction. `merge` is what makes `RichAsyncFunction` usable for counters, sums, and set unions.


### 6.3 Checkpoint integration (`CheckpointedFunction`)
```java
void snapshotState(FunctionSnapshotContext ctx) {
    // ⚠️ MUST be MEMTABLE flush, not plain flush() — see §16.2
    await(db.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE)));
    CheckpointCreateResult cp = await(admin.createDetachedCheckpoint(checkpointOptions));
    String cpId = cp.id();           // String, not UUID
    handleState.clear();
    handleState.add(new Handle(dbPath, cpId, keyGroupRange));
}
void initializeState(...) { /* MUST clone-from-pinned-checkpoint, NOT plain writer reopen — §6.6. Writer reopen resurrects post-barrier WAL. */ }
```
- Store the handle triple `(dbPath, slateCheckpointId, keyGroupRange)`. **This is your version of Flink's `KeyedStateHandle`**. The module serializes it as JSON with the fields `shard_index`, `db_path`, `checkpoint_id`, `key_group_start`, `key_group_end` and `max_parallelism`. Once a checkpoint exists, those field names are on-disk format.
- Use **union operator list state**, not keyed state. On restore, Flink gives every new subtask the *whole* list of old handles, and each subtask picks the ones it must read.
- **An empty handle list on restore means the operator state was lost.** Fail the restore. Opening a fresh database there silently starts the job from empty state.
- **Wait for in-flight work before the flush.** The snapshot must wait for every pending write and every async continuation that writes, then flush. Once any write has failed, fail every later checkpoint, because the failed write is not in the flushed state. A step still running after the operation timeout should fail the checkpoint rather than hold the barrier until Flink's checkpoint timeout.
- **DB naming:** name the DB after something stable, such as `s3://bucket/<jobId>/<operatorUid>/<uuid>/`. **Do not use `subtaskIndex` on its own**, because rescale reassigns it. The module does use the subtask index as `shard_index`, but only inside a per-state root (`<db-path-prefix>/<stateName>/shard-NNNNN/<generation>`) and only because every restore clones into a new generation and the handle carries the key-group range.

### 6.4 Rescale (one-DB-per-subtask case)

Rescale happens **only when you restore from a savepoint or a checkpoint**. Each subtask's handle travels in Flink **union list state**. On restore, every subtask gets the full list and rebuilds from the old shards that overlap its new key-group range. Scaling up is a projection. Scaling down is a union. §16.18 verified this:

```
  maxParallelism = 128 key groups (FIXED forever). Each subtask owns a contiguous
  KeyGroupRange; one SlateDB per subtask. Rescale happens ONLY at savepoint→restore.

┌──────────────────────────────────────────────────────────────────────────────────────┐
│  RUN 1   parallelism = 2                                                             │
│    subtask0  kg[  0.. 63]  → db-p2-s0     subtask1  kg[ 64..127] → db-p2-s1          │
└──────────────────────────────────────────────────────────────────────────────────────┘
        │ stop-with-savepoint  → each subtask: flush memtable→L0, createDetachedCheckpoint,
        │                         write "dbPath|cpId|kgLo|kgHi" into UNION LIST STATE
        ▼
   savepoint  holds union-list = [ (db-p2-s0, cp, 0-63), (db-p2-s1, cp, 64-127) ]
        │  restore at NEW parallelism → Flink hands EVERY subtask the FULL list
        ▼
┌──────────────────────────────────────────────────────────────────────────────────────┐
│  RUN 2   parallelism = 4     UPSCALE — each new subtask PROJECTS its slice           │
│    s0 kg[ 0-31] ← project db-p2-s0 to [0,31]      (old s0 [0-63] ⊇ new)              │
│    s1 kg[32-63] ← project db-p2-s0 to [32,63]     (old s0 split in two)              │
│    s2 kg[64-95] ← project db-p2-s1 to [64,95]     (old s1 [64-127] ⊇ new)            │
│    s3 kg[96-127]← project db-p2-s1 to [96,127]    (old s1 split in two)              │
│    → 1 old shard feeds 2 new subtasks; each clones+clips (shallow, no copy)          │
└──────────────────────────────────────────────────────────────────────────────────────┘
        │ stop-with-savepoint  (4 handles now in union list)
        ▼
┌──────────────────────────────────────────────────────────────────────────────────────┐
│  RUN 3   parallelism = 1     DOWNSCALE — the one subtask UNIONS all it owns          │
│    s0 kg[0-127] ← union( db-p4-s0[0-31], db-p4-s1[32-63],                            │
│                          db-p4-s2[64-95], db-p4-s3[96-127] )                         │
│    → 4 old shards → 1 new DB (withSource ×4); ranges adjacent+non-overlapping        │
└──────────────────────────────────────────────────────────────────────────────────────┘

  Invariants (why it's correct & exactly-once, §16.18):
   • each key group owned by exactly ONE old subtask → clean partition, no merge conflict
   • ranges contiguous+adjacent by construction (big-endian kg prefix, §17.3) → union legal
   • cpId rides in the SAME Flink checkpoint as the data → restore aligns state to that point
   • upscale = split one shard (projection); downscale = merge many (union)
```

The hand-written scan-copy below predates projection and union (§16.17). **Use the projection and union approach above instead.** This is the scan-copy version, kept for reference:
```java
KeyGroupRange target = computeKeyGroupRangeForOperatorIndex(maxP, newP, subtaskIndex);
List<Handle> sources = allHandles.filter(h -> intersects(h.range, target));  // from union state

Handle base = sources.max(byOverlapWith(target));          // 1. base = largest overlap
// 2. Adopt base via shallow clone at its pinned checkpoint — near-zero copy
CloneSourceSpec spec = CloneSourceSpec.withCheckpoint(base.dbPath, base.slateCpId); // slateCpId: String
// optional physical clip: set projection on the SOURCE SPEC (not the builder) to clone only your slice — §14.2
// spec = spec.withProjectionRange(targetAsKeyRange);
CloneBuilder cb = admin.createCloneBuilderFromSource(spec);
cb.withClonePath(myNewPath); cb.withObjectStore(store);
await(cb.build());
Db db = await(new DbBuilder(myNewPath, store).build());
// 3. Merge every OTHER source: scan only the key-group slice in `target`, copy in
for (Handle s : sources) { if (s==base) continue;
    KeyGroupRange slice = intersection(s.range, target);
    DbIterator it = await(srcDb.scan(keyRangeFor(slice)));   // scan-and-write (no SST ingest)
    /* put each kv into db */
}
// 4. Clip out-of-range key groups — see below
```
**How to clip when there is no range delete:**
- The cheapest clip is no clip. Reads and writes only touch the key groups you own, so nothing ever asks for the extra groups you brought along. You have no choice anyway, because `deleteRange` does not exist.
- To reclaim the space, use `withProjectionRange` on the clone, run a background scan that writes tombstones, or wait for the next rebuild.

One property makes all of this work: every key group belonged to exactly one old subtask, so **there is nothing to merge.** Scaling up is cheap, because it is a clone plus a small copy. Scaling down is where the bytes move.

The better approach is RFC-0004 projection and union (✅ verified, §16.17). Java reaches both through `CloneBuilder`:
- **A split, which is scale-up, is a projection.** `cb.withProjectionRange(range)` clones one key range only. It copies almost nothing.
- **A merge, which is scale-down, is a union.** Call `cb.withSource(spec)` once per source, then `build()`. It joins the non-overlapping shards with no scan-copy.
```java
// downscale: union the ranges this subtask now owns (one withSource per old shard)
CloneBuilder cb = admin.createCloneBuilderFromSource(
        new CloneSourceSpec(shardA, null, keyRangeFor(rangeA)));   // 1st source + its range
cb.withSource(new CloneSourceSpec(shardB, null, keyRangeFor(rangeB)));  // APPENDS 2nd source
cb.withClonePath(myNewPath);
await(cb.build());   // myNewPath = union(A,B), referencing both shards' SSTs
```
**SlateDB checks three union rules.** The sources must **not overlap**. They must be **adjacent**. And each source's **WAL must be flushed to L0** first. The key-group prefix (§6.1) makes the ranges non-overlapping and adjacent on its own. ⚠️ You must record which range each DB owns, because SlateDB does not.

### 6.5 Clone lifecycle caveat (GC)
A clone is **not standalone**. It reads the parent's SSTs from the parent's path, and it keeps them alive with a checkpoint. Two consequences follow:
- You **cannot delete** the old pre-rescale DBs while a clone still points at their SSTs. **GC must respect the checkpoint references.**
- Enough rescales build **chains of clones**. Run a full compaction from time to time to collapse the chain. If you do not, reads get slower and start spreading across several paths.
- Configure GC through `garbage_collector_options`. ⚡ **The Java binding has no manual GC trigger.** An earlier version of this line named `Admin.runGcOnce`. That method does not exist. `javap` on the 0.14.1 jar gives `AdminInterface` 13 methods, listed in §5.3, and none of them touch GC. No class in the 444-class binding exposes one either. GC runs only as the background poller that you configure through `garbage_collector_options`, so from Java you can set two things: `interval` and `min_age`. §16.13 measures what that costs you. If you need a one-shot run, look for it in the `slatedb` CLI. Nobody here has checked whether the CLI has one.

### 6.6 Exactly-once semantics: the trap

SlateDB makes writes durable on its own schedule, not on Flink's. So after a restore, the DB holds writes that happened after the barrier. **How you reopen the DB decides whether you keep exactly-once:**

| Open mode | Post-checkpoint writes | Verified in | Safe as authoritative state? |
|---|---|---|---|
| **Checkpoint-pinned READER** (`DbReaderBuilder.withCheckpointId`) | ✅ **excluded.** The manifest `next_wal_sst_id` bounds the WAL replay | `db_reader.rs` | ✅ a clean point-in-time snapshot |
| **Normal WRITER reopen** (`DbBuilder.build` on an existing DB) | ❌ **RESURRECTED.** `WriterFencer::fence` scans object storage and replays all post-barrier WAL into a new L0 | `fence.rs` | ❌ **breaks exactly-once** |

**So in `initializeState`, do not reopen the writer.** Clone from the pinned checkpoint with `CloneSourceSpec.withCheckpoint`. That gives you a fresh writable DB on the checkpoint's manifest, with none of the post-checkpoint WAL. **The clone on restore is what makes exactly-once work.** Reopening the writer directly is not safe.

There is one other option: write only records that are safe to write twice, or use `merge` for everything.

> ✅ **Verified (§12.8):** `clone.rs` copies WAL in the range `[replay_after_wal_id+1, next_wal_sst_id)` only, so no post-checkpoint WAL comes along. This is correct for the single-source case.

---

## 7. Compaction Strategy

By default, SlateDB's compactor runs **inside the writer process**, which means inside the TaskManager JVM, on Tokio threads.

### 7.1 Deployment options

A compactor does two jobs, and 0.14.1 lets you run them in different places. The **coordinator** reads the manifest, picks what to compact, and commits the result. The **worker** does the merging: it reads the input SSTs and writes the output SSTs. `CompactorOptions.worker` is `Some(...)` by default (`config.rs:1157`), so by default one embedded process does both jobs.

| | Embedded (default) | Coordinator embedded, workers out | Both out |
|---|---|---|---|
| Setup | none | `compactor_options.worker = null` + `slatedb run-worker` processes | `compactor_options = null` + `run-compactor --no-embedded-worker` + `run-worker` |
| CPU and I/O on the TM | **competes with the stream work, x N/P instances** | manifest polls only | none |
| Shipped in 0.14.1? | ✅ | ✅ | ✅ |
| Best when | you write 10 MB/s or less in total (§8.1) | you want the scheduling local and the merging elsewhere | you write 100 MB/s or more, or you run many shards |

- **To turn off the worker only:** `settings.set("compactor_options.worker", "null")`. The check is at `db/builder.rs:689`. ⚠️ Leaving `worker` out of your JSON does **not** turn it off. The field carries `#[serde(default = "default_compaction_worker_options")]`, which returns `Some(...)` on purpose. This stops an incomplete config from disabling compaction without your knowledge (`config.rs:1279-1287`).
- **To turn off both:** `settings.set("compactor_options", "null")`. The check is at `db/builder.rs:633-638`.
- Consider `garbage_collector_options` at the same time. It is also `Some` by default (`config.rs:993`), and it also runs on TaskManager threads, every 60 s with a 300 s min-age (`garbage_collector.rs:55-56`).
- Set `compactor_options` or `DbBuilder::with_compactor_builder`. Never set both.
- **One writer only.** Never run two coordinators against one DB. §7.1b shows what happens if you do.

Distributed compaction (RFC-0025) **already ships**. That corrects the earlier claim that it was on the roadmap only. The protocol is at `compactor_state.rs:246`, as `Submitted -> Scheduled -> Running -> Compacted -> Completed`. The worker's claim path is at `compaction_worker.rs:331`: `poll_and_claim` does an optimistic CAS on `.compactions`, then checks against a manifest read *after* the claim. The heartbeat-timeout reclaim is at `compactor.rs:734`, in `reclaim_stale_workers`. The CLI exposes both halves (`slatedb-cli/src/args.rs:205,218`). Many workers on one DB is supported. Many *coordinators* is not.

### 7.1a The standalone recipe, and the compression bug it hides (⚡)

```bash
# coordinator: schedules and commits, executes nothing
slatedb --env-file .env --path s3://bucket/flink-state/<job>/op-<hash>/<subtask> \
        run-compactor --no-embedded-worker

# workers: execute claimed jobs. Run as many as you want.
slatedb --env-file .env --path s3://bucket/flink-state/<job>/op-<hash>/<subtask> run-worker
```

The object store settings come from environment variables (`admin.rs:736`): `CLOUD_PROVIDER`, `AWS_BUCKET`, `AWS_REGION`, and the credentials.

The embedded worker in `run-compactor` writes SSTs with no compression. `CompactorBuilder::build` builds its `SsTableFormat` with `..SsTableFormat::default()`, and the builder has no compression field at all (`db/builder.rs:1216-1220`, with the fields at `:1037-1053`). So the worker gets `compression_codec: None` and `min_filter_keys: 0`. This backend writes Zstd (`SlateDbOptions.java:37`). Reads still work, because each SST footer records the codec it used (§16.22). But every compacted level comes out about 10x larger than the L0 SSTs it was built from. `CompactionWorkerBuilder::build` does respect both settings (`db/builder.rs:1437-1438`), and `run-worker` is the only CLI path that reads them (`slatedb-cli/src/main.rs:404-425`). So `--no-embedded-worker` plus `run-worker` is not a preference. It is the only correct setup. `run-compactor` hardcodes `CompactorOptions::default()` (`main.rs:73`) and ignores config files.

The worker reads `Settings::load()`, which layers the sources in this order: the defaults, then `SlateDb.json`, then `.toml`, then `.yaml`, then `.yml`, then the `SLATEDB_` environment variables (`config.rs:951-960`). The `Env` provider has no `.split()`, so **environment variables can set top-level keys only.** The nested worker options need a file in the process's working directory:

```json
{
  "compactor_options": {
    "worker": {
      "compression_codec": "Zstd",
      "min_filter_keys": 1000,
      "max_sst_size": 1073741824,
      "max_subcompactions": 8,
      "max_concurrent_compactions": 8,
      "bytes_to_fetch": 8388608,
      "max_fetch_tasks": 8
    }
  }
}
```

The doc comments on `compression_codec` and `min_filter_keys` both say "Must match the writer's" (`config.rs:1242-1252`). Take them at their word.

### 7.1b Start them in the wrong order, and a second coordinator kills the first DB handle

When `init_compactor` starts, it increments `compactor_epoch` in the manifest (`manifest/store.rs:52-67`, with the CAS loop at `slatedb-txn-obj/src/lib.rs:290-328`). The next time the older compactor touches the manifest, `check_epoch` fails with `Fenced` (`lib.rs:402-412`). That error does not stay where it happened:

```
sidecar starts → compactor_epoch++ → embedded coordinator's next refresh returns Fenced
  → the handler's `handle()` returns Err → MessageDispatcher::run exits with it (dispatcher.rs:305-332)
  → TaskMonitor::run writes it into the shared DbStatusManager and cancels every token (dispatcher.rs:577-615)
  → check_closed() now fails (db.rs:599-607)
  → every subsequent get/put/flush on that DB throws, from 11 call sites in db.rs alone
```

One fenced background task takes down the whole DB handle, and the Flink subtask with it. So follow this order: **deploy with the compactor turned off, restart the job, then start the sidecars.** Never the other way around, and never with both running at once.

Two smaller operational notes. First, the coordinator pins a 900 s checkpoint before every manifest write (`compactor_state_protocols.rs:246-256`). So repeated sidecar restarts leave a trail of pinned checkpoints that keep SSTs alive. That is the same hardcoded 15 minutes that §16.13 measured. Second, the sidecar needs the DB path, and the path contains the Flink JobID (`SlateDbStateBackend.java:177`), so it changes on every job submission. You have three options, from worst to best. Write the path out by hand for each deployment. Or run a supervisor that LISTs for `*/op-*/*/manifest/` and starts a coordinator for each path it finds. Or switch to shard-per-bucket (§7.2), which keeps the paths stable.

### 7.2 Why shard-per-bucket helps compaction
One DB per subtask gives you N compactors per TaskManager, *and* N compactor targets that move on every rescale, because the paths contain clone UUIDs. Shard-per-bucket gives you DB paths that survive a rescale, so the set of `run-compactor` targets is fixed and you never re-point anything.

Sharding does **not** reduce the compaction work per subtask. A subtask ingests R/P regardless of N. What more shards give you is smaller pieces: each compaction is shorter, and there are more independent compaction streams. You pay for that with N manifests, N coordinators, and N times `max_unflushed_bytes`. §8.1 has the sizing.

### 7.3 Compaction does not block writes
Compaction does not block writes by itself. It reads SSTs that never change and writes new ones, while the writes take a separate path into the WAL, the memtable, and new L0 files. CAS and epoch fencing keep the writer and the compactor apart: on a conflict, one of them retries, and neither one waits for the other. A standalone compactor is safe to run against a live writer. SlateDB's `test_compactor_compacts_l0` verifies it.

**Writes DO block once compaction falls behind, through L0 backpressure:**
```
compaction can't keep up → L0 SST count climbs → hits threshold → writes PAUSE
→ processElement blocks on db.put/merge → operator stalls → Flink backpressure
→ checkpoint slows / times out
```
That chain is the failure that takes down the whole pipeline. §8 lists the settings that control it.

There is a separate cost. With the default `await_durable=true`, each write blocks until it is durable in S3. That takes milliseconds, group-committed once per `flush_interval`, which is 100ms. **You can set `await_durable=false` and keep exactly-once** (§17.7). Durability happens at the barrier memtable flush, and Flink replays the source to rewrite anything lost before the barrier. So `false` plus a barrier flush gives you exactly-once and much better speed. See also §17.8, on putting the WAL on a fast store, and §17.9, on how a WAL that keeps failing kills the DB.

---

## 8. Write Backpressure & Tuning (verified defaults)

`Settings::default()`:

| Field | Default | Meaning / action |
|---|---|---|
| **`l0_max_ssts_per_key`** | **8** | ⚠️ **The main reason writes stall.** Writes pause once a key has 8 uncompacted L0 SSTs. Raise it to 24 or 48 to survive bursts. The cost is that point reads touch more files |
| `l0_max_ssts` | 8 | The total L0 cap, for manifest bookkeeping. It stalls flushes indirectly |
| `max_unflushed_bytes` | **1 GiB** | Memory backpressure, and the largest single memory user (§9). Cut it to **384 MiB** per DB, and no lower (§8.1) |
| `l0_sst_size_bytes` | 64 MiB | The size at which the memtable freezes |
| `max_wal_flushes_before_l0_flush` | 4096 | Force a freeze after this many WAL flushes |
| `l0_flush_parallelism` | 4 | The number of parallel memtable-to-L0 flushers |
| `flush_interval` | 100 ms | How often the WAL flushes to the object store. Irrelevant once the WAL is off |
| `wal_enabled` | true | **Turn it off on the backend route** (§6.3): durability comes from the barrier's memtable flush, and Flink replay rewrites anything lost before it. Off kills the WAL PUT stream (10/s/DB under load) and the WAL GC sweep. The backend sets it off and rejects `state.backend.slatedb.settings.wal_enabled`, because SlateDB 0.18.1 refuses a clone with a key range from a database with a WAL. Keep it on for the manual and PyFlink routes, whose `await_durable=true` writes need it |

`CompactorOptions::default()`:

| Field | Default | Action |
|---|---|---|
| `poll_interval` | **5 s** | How often the compactor checks the manifest. A burst can fill 8 SSTs inside one poll window, which stalls writes for up to 5s. Drop it to about 1s to react faster. You pay N manifest GETs for it |
| `max_concurrent_compactions` | 4 | Lower this when the compactor is embedded, so that N compactors do not consume all the TaskManager CPU |
| `commit_compacted_interval` | 1 s | How often finished compactions are published to the manifest, batched into one CAS. Until that tick, the compacted-away L0 SSTs still count against both stall caps, and GC cannot touch the inputs. Per-cell values in §8.1 |
| `manifest_update_timeout` | 300 s | Leave it. A give-up bound on CAS retries, not a cadence; nothing in the matrix moves it |
| `worker_heartbeat_timeout` | 30 s | Reclaim the job from a stalled worker |

`l0_max_ssts_per_key` is the most important setting here. At the default of 8, with `poll_interval=5s`, a burst of writes can stall for up to 5s.

**Do not let it deadlock.** The default scheduler puts its L0 trigger below `l0_max_ssts`, so compaction starts before writes stall. Keep that relationship if you write your own scheduler.

**Watch the period right after a rescale.** A clone or a union merge can push the L0 count over the limit for a while. Writes will stall until compaction drains it.

Use the dynamic JSON setter:
```java
Settings s = new Settings();
s.set("l0_max_ssts_per_key", "32");
s.set("max_unflushed_bytes", "134217728");   // 128 MiB
s.set("compactor_options.poll_interval", "...");
s.set("compactor_options.max_concurrent_compactions", "2");
DbBuilder b = new DbBuilder(path, store); b.withSettings(s);
```

---

### 8.1 Recommendation matrix: throughput against checkpoint interval

Everything below comes from reading the source, with one exception: the idle request rate, which §16.23 later measured at 8.0 req/s against the 7.9 predicted here. Nobody has measured the rest. §11 still lists L0 backpressure as unverified under real load. Use these numbers as starting points, and watch two metrics: `db.l0_stall_count{type="num_ssts_per_key"}` and `db.backpressure_count` (§18.1).

#### The two rates that drive every setting

Two separate things create L0 SSTs, and the second one is easy to miss. The first is size, through `l0_sst_size_bytes` (`batch_write.rs:329-330`). The second is the checkpoint barrier. `checkpoint()` calls `flushWithOptions(MEM_TABLE)` (`SlateDbResource.java:198`), which reaches `request_batch_writer_flush(true)` and freezes the active memtable unless the memtable is completely empty (`batch_write.rs:364-375`). So **`l0_sst_size_bytes` caps the size of an SST. It never sets a minimum.** Short checkpoint intervals produce small L0 SSTs, and no setting prevents that.

```
p  =  r / l0_sst_size_bytes  +  1 / checkpoint_interval        (L0 SSTs per second per DB)
      \___ size trigger ___/     \___ barrier flush ___/
```

There is a third trigger: `max_wal_flushes_before_l0_flush` x `flush_interval` = 4096 x 100 ms, which is about 410 s. It only matters below about 0.16 MB/s per DB.

Your headroom before a stall is 4 SSTs, not 8. The size-tiered scheduler proposes no work until it sees `min_compaction_sources` = 4 L0 SSTs (`size_tiered_compaction.rs:372-378`, where `clamp_min` returns `None` below the threshold). Writes stop at `l0_max_ssts` = 8, or at `l0_max_ssts_per_key` = 8 (`memtable_flusher/tracker.rs:288,292`, and again per segment at `:315,321`). Those four SSTs must cover the whole round trip:

```
l0_max_ssts  ≥  min_compaction_sources  +  p × L
L ≈ coordinator poll_interval + 1.5 × worker compactions_poll_interval + merge time
```

The 1.5 factor comes from the worker ticker's `.with_jitter(0.5, rand)` (`compaction_worker.rs:856-873`), which picks a uniform value between 0.5x and 1.5x the interval (`dispatcher.rs:158`). At stock settings, which are 5 s and 5 s, L comes to about 12.5 s plus the merge time, spread across four separate tickers.

That formula omits two terms that matter once you tune the others. A finished merge is invisible until the coordinator's `commit_compacted_interval` tick publishes it to the manifest (`compactor.rs:542-556`), and the writer only sees the published manifest on its next `manifest_poll_interval` refresh. So the full loop is L plus `commit_compacted_interval` plus 1 s of writer poll, about 2 extra seconds at stock. Raising the commit interval therefore eats stall headroom directly, one SST per second at Profile B's rates. The same tick is also a fixed cost: its `load_compactions` poll is 3 of the 7.9 idle requests per second per DB (§16.23), the largest single line item behind one knob.

#### Shard count N

Pick N so that each DB ingests single-digit MB/s. Then make sure N is at least your highest intended parallelism, because two subtasks cannot share one shard (§4.1).

| Total write rate | N | Per-DB rate | Per-shard state ceiling |
|---|---|---|---|
| 1 MB/s | max(4, P) | 0.25 MB/s | any size |
| 10 MB/s | max(8, P) | 1.25 MB/s | about 2.5 TB at the stock `max_sst_size` |
| 100 MB/s | max(16, P) | 6.25 MB/s | raise `max_sst_size` to 1 GiB first, then about 10 TB |

⚡ **`max_sst_size` defaults to 256 MiB** (`config.rs:1268`), not to the 1 GiB that §5D claimed. The 1 GiB figure appears in a doc-comment example only (`config.rs:64`). §5D is corrected.

The manifest caps a shard, as §5D says. It names every live SST, every CAS rewrites it in full, and every checkpoint is a CAS. At an estimated 150 bytes per SST entry, 10,000 SSTs make a 1.5 MB object, rewritten once per barrier per DB. So the limit is the SST count times the barrier rate, not the total bytes. The per-entry figure is a guess. Nobody has measured a manifest holding millions of SSTs (§11).

#### The matrix

The per-DB numbers use the N values above, with `l0_sst_size_bytes` at its 64 MiB default. The "L0 SST size" column is what the barrier writes. That is why most cells sit well below 64 MiB.

| Write rate | Checkpoint interval | N | r/DB | L0 SST size | L0 SSTs/s/DB | Profile |
|---|---|---|---|---|---|---|
| **1 MB/s** | 1 s | 4 | 0.25 MB/s | 0.25 MB | 1.00 | **B** |
| | 10 s | 4 | 0.25 | 2.5 MB | 0.10 | **A** |
| | 1 min | 4 | 0.25 | 15 MB | 0.021 | **A** |
| | 5 min | 4 | 0.25 | 64 MiB | 0.007 | **A** |
| | 10 min | 4 | 0.25 | 64 MiB | 0.005 | **A** |
| **10 MB/s** | 1 s | 8 | 1.25 MB/s | 1.25 MB | 1.02 | **B** |
| | 10 s | 8 | 1.25 | 12.5 MB | 0.12 | **C** |
| | 1 min | 8 | 1.25 | 64 MiB | 0.036 | **A** |
| | 5 min | 8 | 1.25 | 64 MiB | 0.023 | **A** |
| | 10 min | 8 | 1.25 | 64 MiB | 0.021 | **A** |
| **100 MB/s** | 1 s | 16 | 6.25 MB/s | 6.25 MB | 1.09 | **B + D** ⚠️ |
| | 10 s | 16 | 6.25 | 62 MB | 0.19 | **C + D** |
| | 1 min | 16 | 6.25 | 64 MiB | 0.11 | **C + D** |
| | 5 min | 16 | 6.25 | 64 MiB | 0.10 | **C + D** |
| | 10 min | 16 | 6.25 | 64 MiB | 0.095 | **C + D** |

These sizes are wire bytes. The freeze check calls `estimate_encoded_size_compacted`, which ignores compression completely (`format/sst.rs:1020`). So with Zstd on, a 64 MiB freeze writes a much smaller object. Zstd measured 10.24x on this workload (§16.22). Compression can only make an SST smaller than the trigger, never larger.

#### Profile A, stock

Seven of the fifteen cells are Profile A and need nothing beyond what `SlateDbResource.java:118-126` already sets. A 5 min checkpoint interval is the friendliest cadence in the table: at 1.25 MB/s per DB and above, the size trigger reaches the 64 MiB cap before the barrier does, so the barrier mostly flushes full-size SSTs and the checkpoint adds almost nothing to p. The one thing worth changing is memory, and only when N/P is greater than 1:

```java
settings.set("max_unflushed_bytes", "402653184");   // 384 MiB
```

⚠️ **§9.4 says to cut this to 64-128 MiB. Do not.** That is unsafe at the default `l0_sst_size_bytes`. The flush pipeline needs `l0_flush_parallelism` (4) x `l0_sst_size_bytes` (64 MiB) = 256 MiB of unflushed data in flight at once. If you cap it at 128 MiB, the memory-backpressure loop at `db.rs:330-400` fires before four flushes can run. You lose the flush parallelism and get a stall with a 30 s wait timeout (`db.rs:355`). 384 MiB has room for the 256 MiB plus some WAL slack. If you must use 128 MiB, cut `l0_sst_size_bytes` to 16 MiB at the same time.

#### Profile B, checkpoint interval of 1 s or less

This produces one forced L0 SST per second per DB, and each one is small. Give L0 more room, and make each compaction consume more of them:

```java
settings.set("l0_max_ssts", "24");
settings.set("l0_max_ssts_per_key", "24");
settings.set("compactor_options.poll_interval", "\"1s\"");
settings.set("compactor_options.scheduler_options.min_compaction_sources", "\"8\"");
settings.set("compactor_options.scheduler_options.max_compaction_sources", "\"16\"");
```

⚠️ `scheduler_options` is a `HashMap<String, String>` (`config.rs:1111`), and SlateDB parses each value with `value.parse::<usize>()` (`config.rs:1318`). So those two values must arrive as **JSON strings**, while the numeric fields beside them must not. A bad value logs a warning and keeps the default silently (`config.rs:1320-1325`). It does not fail the build.

At a `poll_interval` of 1 s, L drops to about 8.5 s. So 8 plus 8.5, which is about 17, fits under 24. Leave `manifest_poll_interval` at its 1 s default. It is the writer's only escape from a stall, because `Db::refresh_manifest()` has no Java binding (§5.5).

#### Profile C, moderate L0 pressure

```java
settings.set("l0_max_ssts", "16");
settings.set("l0_max_ssts_per_key", "16");
settings.set("compactor_options.poll_interval", "\"2s\"");
```

#### Profile D, 100 MB/s with compaction out of the TaskManager

At this rate the L0 count no longer limits you. Compaction bandwidth does. Size-tiered compaction with `min_compaction_sources` = 4 rewrites each byte about log₄(state_per_shard / l0_sst_size_bytes) times. At 1 TB per shard that is log₄(16,000), which is about 7. So 6.25 MB/s of ingest per DB pulls about 44 MB/s of compaction reads and about the same in writes. Across 16 shards that is about 700 MB/s each way. Do not run that on Tokio threads in the same JVM as your stream operators.

In the TaskManager:

```java
settings.set("compactor_options", "null");
settings.set("garbage_collector_options", "null");
settings.set("manifest_poll_interval", "\"2s\"");
```

Then run the coordinator and the workers as sidecars, as in §7.1a, with the `SlateDb.json` shown there. Embedded compaction works up to 10 MB/s. Above that, move it out.

#### `commit_compacted_interval` by cell

Modeled like everything else here, not measured. The two forces: each second of commit
interval adds a second to the stall-recovery loop, and each tick costs about 3 req/s/DB
even when idle.

| Cells | Setting | Why |
|---|---|---|
| Profile B (any rate, 1 s checkpoints) | **1 s, do not raise** | p is about 1 SST/s, so every second of commit delay is one more uncommitted L0 against the 24 cap. B's budget already sits near 19 of 24; a 5 s commit interval leaves a margin of one SST |
| Profile A at 10 s checkpoints (1 MB/s row) | **5 s** | p = 0.10 against 4 SSTs of stock headroom tolerates L of about 40 s; commit at 5 s puts the loop near 19 s. Cuts the ticker's idle cost from 3 to 0.6 req/s/DB |
| Profile A at 1 min, 5 min, and 10 min checkpoints | **5 s**, or **30 s** when N/P > 1 or shards sit mostly idle | p of at most 0.036 tolerates L in the hundreds of seconds; even 30 s keeps p x L under 1.6 of the 4-SST headroom. 30 s takes the ticker to 0.1 req/s/DB, and parking beats both (§16.23) |
| Profile C (10 MB/s at 10 s) | **2 s**, matching C's `poll_interval` | Headroom is 12 SSTs at p of 0.19 or less; the loop stays around 13 s and the ticker cost halves |
| Profile D (100 MB/s, sidecar compaction) | **1 s, in the sidecar's `SlateDb.json`** | The TaskManager side sets `compactor_options` to null, so the knob moves to the sidecar. Commit cadence quantizes the compaction ladder: a tier's output becomes the next tier's input only after it is published, and at 44 MB/s of per-DB compaction each way, pipeline dead time costs more than 3 req/s ever will |

Do not set it below 1 s anywhere. Commits happen when merges finish, merges finish at
`poll_interval` cadence, and a faster ticker just polls compaction state more often for
nothing.

#### `manifest_poll_interval`, the coordinator's `poll_interval`, and the GC sweeps by cell

Same status as the rest of §8.1: modeled, with only the idle rate measured. The writer's
manifest poll is about 3 of the 7.9 idle req/s/DB, the coordinator's refresh about 1.2 (6
requests per tick at 5 s), and all six GC sweeps together about 0.1.

| Knob (default) | B | A at 10 s | A at 1 min and longer | C | D (sidecar) |
|---|---|---|---|---|---|
| `manifest_poll_interval` (1 s) | **1 s, never raise** | 1-2 s | 1-2 s ⚡ (10 s caused 30-60 s checkpoints, below) | 2 s | 2 s (already in the D block) |
| `compactor_options.poll_interval` (5 s) | 1 s (B block) | 5 s stock | 5 s, or 10 s mostly idle | 2 s (C block) | 2 s in the sidecar |
| GC sweep `interval`s (60 s each) | 60 s | 60 s | 60 s, or 300 s mostly idle | 60 s | 60 s |

Why each line is shaped that way:

`manifest_poll_interval` is the writer's only escape from a stall, since
`Db::refresh_manifest()` has no binding (§5.5), and it is the last term of the recovery
loop. It can never exceed the headroom arithmetic: the worst cell per column above stays
under its budget (A at 10 s with commit 5 s and poll 2 s runs the loop at about 19.5 s,
p x L about 1.9 of 4; the fully relaxed A-long column with commit 30 s and both polls at
10 s reaches about 57 s, p x L about 2.1 of 4). It is also the fence-discovery and
external-change channel. The headroom arithmetic allows 10 s, but the live job below did
not: keep it at 1-2 s in every column. The module pins 1 s.

⚡ **Observed on a live job** (2026-08-18): `manifest_poll_interval` at 10 s pushed Flink
checkpoint times to about a minute. Here is the chain, one step at a time:

1. A checkpoint starts by flushing the memtable to L0.
2. If L0 is full (`l0_max_ssts`), that flush has to wait in a queue. It cannot skip
   ahead of older flushes that are already waiting (`tracker.rs`, #1687).
3. Compaction makes room in L0, but the writer does not see the new room until its next
   manifest poll. That is what `manifest_poll_interval` controls.
4. So every time the queue waits for room, it waits up to 10 s just to notice the room
   exists. Making enough room takes several rounds of this. Three or four rounds is
   40-60 s, and the checkpoint sits behind all of it.
5. A function with several states snapshots all of them in one barrier, so one state
   with a slow poll makes the checkpoint of the whole function slow. In a shadow
   deployment a 10 s setting on one state took every checkpoint to 30-60 s.

How to tell this is happening to you: `db.l0_stall_count` climbs whenever checkpoints
get slow. The fix: keep this setting at 1-2 s. If the goal was fewer object-store
requests, turn the WAL off instead (`wal_enabled=false`, backend route only). That saves
about 10 PUT/s per DB, four times what the 10 s poll saved, and none of it is on the
checkpoint path.

The coordinator's `poll_interval` is scheduling latency. §8's warning stands: a burst can
fill the L0 budget inside one poll window, and the period right after a rescale is
exactly such a burst, so raising it past 10 s trades idle requests for stall risk at the
worst moment. In the D sidecar it works like `commit_compacted_interval`: scheduling
delay quantizes the compaction ladder, and one sidecar process's polling is too cheap to
save.

The GC sweeps are the wrong knob to tune for cost, at 0.1 req/s total. What matters in
`garbage_collector_options` is `min_age` (300 s on every sweep): it is the safety window
that keeps a concurrent reader, a clone in progress, or a bootstrap discovery from having
files deleted out from under it, so treat 300 s as a floor, and note the config's own
examples run it at 86400 s. The backend rejects a `min_age` below 300 s in `configure()`. Do not expect `min_age` or the sweep intervals to speed up
space reclamation either: §16.13 measured that deletion waits on the compactor's own
hardcoded 900 s checkpoint, not on `min_age`. The one cell where the arithmetic is worth
knowing is Profile D, where that 15-minute hold means about 40 GB of orphaned SSTs per DB
in steady state (44 MB/s of compaction output times 900 s), and no GC setting reachable
from Java changes it. Two side notes: the WAL sweep is the busy one when writes
flow (a WAL object lands every `flush_interval`, 10 per second per DB, so do not lengthen
`wal_options.interval` on B, C, or D cells), and `detach_options.interval` (60 s) is the
reclamation latency for expired finite-lifetime pins, which only matters if
`state.backend.slatedb.checkpoint.lifetime` is ever set finite. A parked shard runs no GC
at all (§16.23).

#### Everything else in the settings surface, by profile

The rest of the knobs, so the sweep is complete. Same modeled-not-measured status.

| Knob (default) | B | A | C | D |
|---|---|---|---|---|
| `wal_enabled` (true) | **false** on the backend route, every cell (§6.3). Keep true wherever `await_durable=true` writes carry the durability story (PyFlink join §3e, manual-route probes) | same | same | same |
| `flush_interval` (100 ms) | moot with the WAL off. WAL on: keep 100 ms, it is the durable-write latency floor | WAL on: 250-500 ms cuts the 10 PUT/s/DB WAL stream 2-5x | keep 100 ms | keep 100 ms; WAL PUTs are noise next to compaction I/O |
| `compression_codec` (SlateDB: null; this backend: **Zstd**, `SlateDbOptions.java:35`) | Zstd, every cell. §16.22: self-describing per SST, switching never breaks old files | same | same | Zstd, and mind §7.1a: only `run-worker` respects it; `run-compactor`'s embedded worker writes uncompressed and inflates compacted levels ~10x |
| `min_filter_keys` (1000) | **100**. B's barrier SSTs run 0.25-6 MB, near or under 1000 keys at typical Flink value sizes, so the deepest L0 stack gets no bloom filters exactly where point reads touch the most files | 1000 stock | 1000 | match the writer in the sidecar worker's own `min_filter_keys` (§7.1a; "must match the writer's", `config.rs:1242-1252`) |
| embedded `max_concurrent_compactions` (4) | 2; N embedded compactors x 4 threads eat the TaskManager | 2, and 1 at the 1 MB/s row | 4 stock | null in the TaskManager; 4 in the sidecar |
| `l0_flush_parallelism` (4) | stock, unless memory-tight | stock; when N/P > 1 and memory-tight, 2, paired with `max_unflushed_bytes` 256 MiB, since the floor is parallelism x `l0_sst_size_bytes` (Profile A note above) | stock | stock |
| worker `max_sst_size` (256 MiB), `max_fetch_tasks` (4) | stock | stock | stock | `max_sst_size` 1 GiB (shard table above); raise `max_fetch_tasks` to 8 against S3 read latency in the sidecar |

Profile-invariant, so they get sentences instead of columns:

- **Never set `default_ttl` on the backend route.** It is unset by default and must stay
  that way: SlateDB would expire Flink's state underneath the backend, silently, while
  Flink's own TTL lives above it in `TtlStateFactory`. The backend rejects
  `settings.default_ttl` in `configure()`. This is a correctness rule, not tuning.
- `manifest_update_timeout` (300 s, top-level and compactor): leave both. They bound how
  long a CAS retries before giving up; no cell benefits from moving them.
- Block cache: 512 MiB per DB by default (`DEFAULT_BLOCK_CACHE_CAPACITY`, §9.1). The
  per-profile question is not size but sharing: one `DbCache` across every instance in
  the JVM whenever N/P > 1 (§12.7, §16.20). Sizing arithmetic stays in §9.
- `object_store_cache_options` (off): the §16.21 disk cache is a per-deployment read-side
  choice, independent of the write-path matrix; nothing here turns it on.
- `SLATEDB_UNIFFI_RUNTIME_THREADS`: cap at 2-4 when N/P > 1 (§4.1, §9). An environment
  variable, not a setting, and per process rather than per DB.
- `compression_codec` and `min_filter_keys` must match between writer and reader
  everywhere they appear, including the sidecar worker's copies of both (§7.1a).

#### TaskManager memory per cell

Five things allocate native memory per DB, and you can share only one of them. The 1664 MiB per DB in §9.1 counts the two caches and the `max_unflushed_bytes` ceiling. Three more items sit outside that number, and at Profile A settings they add up to more than the caches do.

| Component | Scope | Profile A/B/C | Counted by `max_unflushed_bytes`? |
|---|---|---|---|
| Block cache and meta cache | **shareable** across DBs | 512 + 128 = 640 MiB per pool | no |
| WAL and immutable memtables | per DB | 384 MiB, which is the cap itself | ✅ yes |
| Active memtable | per DB | up to 64 MiB (`l0_sst_size_bytes`) | ❌ **no** |
| In-flight L0 encodes | per DB | up to 4 x 70 MiB = 280 MiB | ❌ **no** |
| Embedded compaction read-ahead and output | per DB | about 128 MiB typical, 1 GiB ceiling | ❌ **no** |

⚡ `max_unflushed_bytes` does not count the active memtable. `maybe_apply_backpressure` adds `wal_buffer.estimated_bytes()` to the `imm_memtable` list and nothing else. The code says why: "Exclude active memtable to avoid a write lock" (`db.rs:322-342`, comment at `:326-327`). The freeze trigger caps the active memtable separately, so the real peak is the cap plus one `l0_sst_size_bytes`.

⚡ Every L0 flush in flight holds a second copy of its memtable. `build_imm_ssts` encodes the whole SST in memory before it uploads a single byte (`flush.rs:30-45`, `sst_builder.rs:358-405`). Every block in the result keeps both the compressed `encoded_bytes` and the uncompressed `Arc<Block>` it came from (`format/sst.rs:226-233`, built at `:286-290`). The uploader keeps that copy on purpose, so that a failed upload does not force a re-encode: "Build once, retry only the upload" (`memtable_flusher/uploader.rs:179-183`). The immutable memtable stays in `imm_memtable` until the flush finishes, so for the length of the flush the same data sits in memory twice. With `l0_flush_parallelism` = 4 and 64 MiB SSTs, that is about 280 MiB that the cap never sees.

⚡ At stock settings, the embedded compactor can read ahead up to 1 GiB per DB. Each input-SST iterator has at most `bytes_to_fetch` x `max_fetch_tasks` = 2 MiB x 4 = 8 MiB outstanding. `config.rs:1214-1220` states this, and `compactor_executor.rs:340-344` implements it. A sorted-run source holds one SST iterator at a time (`sorted_run_iterator.rs:78`), so there is one iterator per source. Multiply the numbers: `max_concurrent_compactions` (4) x `max_subcompactions` (4) x `max_compaction_sources` (8) x 8 MiB = 1024 MiB. One job over four L0 sources is about 128 MiB, and that is the number to plan for. The 1 GiB is what a burst can reach. **Profile B doubles the ceiling to 2 GiB**, because it raises `max_compaction_sources` to 16. Hold the ceiling down with `compactor_options.worker.max_concurrent_compactions` or `compactor_options.worker.bytes_to_fetch`. If you move compaction out as in Profile D, all of it leaves the TaskManager.

These totals assume P = 8, with 4 slots per TaskManager and one `DbCache` shared by every instance in the JVM:

| Cell | N | N/P | DBs/TM | per-DB peak | compaction | shared cache | subtotal | **reserve (x1.25)** | reserve if cache **not** shared |
|---|---|---|---|---|---|---|---|---|---|
| 1 MB/s | 8 | 1 | 4 | 0.71 GiB | 0.13 GiB | 0.63 GiB | 4.0 GiB | **5.0 GiB** | 7.3 GiB |
| 10 MB/s | 8 | 1 | 4 | 0.71 | 0.13 | 0.63 | 4.0 | **5.0 GiB** | 7.3 GiB |
| 100 MB/s (Profile D) | 16 | 2 | 8 | 0.71 | 0 (sidecar) | 0.63 | 6.3 | **7.9 GiB** | 13.4 GiB |

The `per-DB peak` column is the 384 MiB cap, plus a 64 MiB active memtable, plus 280 MiB of encode copies. The x1.25 factor is the slack from §9.4, for soft limits that overshoot and for fragmentation. The last column is what you would need without a shared cache. To share one, call `builder.withDbCache(shared)` with a single `DbCache` built once. §16.20 shows this is safe for foyer, and §16.12 uses it across 8 instances.

#### Which Flink memory setting to change

Pin **JVM Overhead**, and leave `process.size` at the pod limit. Overhead is the one part of Flink's memory model that means native memory this process uses but Flink did not allocate. It does two things that nothing else does:

- It only subtracts. `deriveProcessSpecWithTotalProcessMemory` removes overhead first and gives the rest to Flink, as `totalFlinkMemory = totalProcess - metaspace - overhead` (`ProcessMemoryUtils.java:109-121`). Nothing allocates from it.
- It stays outside the direct-memory limit. `getJvmDirectMemorySize()` is `frameworkOffHeap + taskOffHeap + network` (`TaskExecutorFlinkMemory.java:127-129`). Overhead is not part of `FlinkMemory` at all, so raising it does not change `-XX:MaxDirectMemorySize`.

The defaults are far too small for a SlateDB reserve: `min 192m`, `max 1g`, and `fraction 0.10`. On any pod larger than 10 GiB, the 1 GiB max is the binding limit. Set `min` and `max` to the same value, and the fraction no longer matters. `capToMinMax` clamps the value to min and logs it (`ProcessMemoryUtils.java:329-336`).

Leave `process.size` at the pod limit, so that you can check the arithmetic. Flink derives `-Xmx` and `-XX:MaxDirectMemorySize` from a number that matches the cgroup, and Flink's own checks catch a config that does not add up.

```yaml
# 16 GiB pod, 4 slots, Profile A/B/C reserve of 5.0 GiB
taskmanager.memory.process.size: 16g
taskmanager.memory.jvm-overhead.min: 6g      # 5.0 GiB SlateDB + 1.0 GiB real JVM native
taskmanager.memory.jvm-overhead.max: 6g
taskmanager.memory.managed.fraction: 0.0
```

| | Profile A/B/C (4 slots) | Profile D (8 slots) |
|---|---|---|
| pod limit | 16 GiB | 32 GiB |
| `jvm-overhead.{min,max}` | **6 GiB** (5.0 reserve + 1.0 slack) | **9 GiB** (7.9 reserve + 1.1 slack) |
| JVM Metaspace (default) | 0.25 GiB | 0.25 GiB |
| -> Total Flink Memory | 9.75 GiB | 22.75 GiB |
| -> Managed Memory | 0 | 0 |
| -> Network Memory | 0.97 GiB | 2.27 GiB |
| -> Task Heap | 8.53 GiB | 20.23 GiB |
| `-Xmx` / `-Xms` | 8.65 GiB | 20.35 GiB |
| `-XX:MaxDirectMemorySize` | 1.10 GiB | 2.40 GiB |

The slack inside overhead covers what overhead is for: thread stacks, the code cache, the uniffi glue, and the GC structures.

`managed.fraction: 0.0` is a separate change. `useManagedMemory()` is false, and with no batch operators and no Python, nothing on this backend uses managed memory. So the default of 0.4 reserves 5.9 GiB of a 16 GiB pod that nobody ever requests.

⚡ If you make that change alone, RSS gets worse. Flink computes managed memory before task heap, and task heap gets whatever is left (`TaskExecutorFlinkMemoryUtils.java:148-174`). So every byte you take from managed memory goes into the heap. On a stock 16 GiB pod, dropping managed memory to zero moves task heap from 7.13 GiB to 13.03 GiB, and `-Xmx` from 7.25 GiB to 13.15 GiB. The JVM commits that heap and keeps it committed, because Flink sets `-Xms` equal to `-Xmx` (`ProcessMemoryUtils.java:348-349`) and does not set `AlwaysPreTouch`. The heap grows into RSS and the GC never returns it. Managed memory is only a number until something claims it. `UnsafeMemoryBudget` is an `AtomicLong`, and segments come from `allocateOffHeapUnsafeMemory` on request (`MemoryManager.java:228-251`), so unused managed memory costs no RSS. Set `managed.fraction: 0.0` together with a pinned overhead, or together with an explicit `task.heap.size`. Otherwise leave it alone.

Do not use `task.off-heap.size` for this. It looks like the right place for native memory. But it counts into `MaxDirectMemorySize` (`TaskExecutorFlinkMemory.java:128`), so it raises the ceiling on the JVM's own direct buffers. SlateDB's buffers are Rust allocations, which that ceiling never controlled. You get a looser limit on the wrong allocator and no reserve.

These numbers were checked against Flink 2.3.0 and 1.20.3. The derivation code and every default above are the same in both.

Watch container RSS, not the JVM metrics. This failure appears as `exit 137` with no `OutOfMemoryError` (§9.2).

The heap you end up with sets the GC pace, and the two changes above work against each other:

| config on a 16 GiB pod | `-Xmx` = `-Xms` |
|---|---|
| stock, nothing set | 7.25 GiB |
| `process.size: 10g` (what this section used to say) | 4.25 GiB |
| **pinned overhead 6g + `managed.fraction: 0.0`** | **8.65 GiB** |
| pinned overhead 6g, managed left at 0.4 | 4.75 GiB |

Pinned overhead alone takes 2.5 GiB off the heap. Managed memory at 0.0 puts back more than that. Together they give you more heap than stock, so young GCs run no more often than they do today. §9.5 covers GC on this backend.

#### The polling bill grows with N, and not with throughput

Every manifest or `.compactions` read is a LIST plus a GET plus a conditional GET. `try_read_latest_unchecked` LISTs the directory and GETs the newest file (`slatedb-txn-obj/src/object_store.rs:347-352`). The sequenced-store boundary check then reads `<root>/gc/<name>.boundary` with an `If-None-Match` conditional GET (`:160-171`, `:694-705`). That conditional GET returns 304 when nothing changed, so it moves almost no bytes. You still pay for the request.

An idle DB at stock intervals makes about 7.9 requests/s. It breaks down as 3 from `manifest_poll_interval` (1 s), 3 from `commit_compacted_interval` (1 s, which calls `load_compactions` at `compactor.rs:553`), 1.2 from the coordinator's `poll_interval` (5 s, because its `refresh` reads compactions and manifest, for 6 requests), 0.6 from the worker's jittered 5 s poll, and the rest from GC.

✅ **That one number has since been measured: 8.0 requests/s** against the 7.9 this arithmetic predicted (§16.23, on a local store with stock intervals). It is the only cell of this section anyone has run. The throughput and memory arithmetic below is still unrun.

| | requests/s/DB | est. $/month/DB | at N=16 |
|---|---|---|---|
| Profile A / C | 7.9 | ~$40 | ~$640 |
| Profile B (1 s polls) | ~12.7 | ~$64 | ~$1,024 |

Most of that money is S3 LIST at $0.005/1000. One request in three is a LIST, and a LIST costs 12.5x what a GET does. These are list-price estimates and not a bill. They put a number on §11's "S3 request cost unmodeled" risk.

#### The one cell not to build

100 MB/s at a 1 s checkpoint interval. Every barrier forces a memtable flush and a manifest CAS per DB. At N=16 that is 16 flushes and 16 CAS every second. Each CAS rewrites a manifest that is megabytes at this state size, on top of about 700 MB/s of compaction. Restore-by-clone also creates a detached checkpoint per barrier (`SlateDbResource.java:203`), and the coordinator pins its own 900 s checkpoint on every manifest write (§7.1b).

If you need second-level freshness at 100 MB/s, do not change the checkpoint interval. Set it to 10 s or more, then get the freshness from `await_durable=false` plus the barrier flush (§17.7). That setup is still exactly-once.

---

## 9. Memory Model & TaskManager Sizing

### 9.1 SlateDB memory is 100% native / off-heap
The Java objects (`Db`, `WriteHandle`, the `byte[]` you get back) are thin FFM/Panama handles of a few kilobytes. The binding uses `java.lang.foreign` (verified: 240 `foreign` refs, class version 66, so you need **Java 22 or later to run** it; see §16.3). The real memory holds **Rust allocations. The JVM never sees them, and GC never frees them.**

| Component | Location | Bound by | Default |
|---|---|---|---|
| Block cache (in-mem SST blocks) | **off-heap** | `DbCache.max_capacity` | **512 MiB** (`DEFAULT_BLOCK_CACHE_CAPACITY`) |
| Metadata cache (indexes + bloom filters) | **off-heap** | split-cache meta capacity | **128 MiB** (`DEFAULT_META_CACHE_CAPACITY`) |
| WAL + **immutable** memtables | **off-heap** | `max_unflushed_bytes` | **1 GiB** |
| **Active** memtable | **off-heap** | `l0_sst_size_bytes`, **not** the cap above | 64 MiB (`db.rs:326-327`) |
| **In-flight L0 encodes** | **off-heap**, uncounted | `l0_flush_parallelism` x SST size x ~1.1 | ~280 MiB (§8.1) |
| **Embedded compaction read-ahead + output** | **off-heap**, uncounted | see §8.1 | ~128 MiB typical, 1 GiB ceiling |
| Bloom filters (see §5B) | **off-heap** (in meta cache) | `bits_per_key` | 10 bits/key, default-on ≥1000 keys |
| Scan read-ahead | **off-heap**, pinned during scan | `ScanOptions.read_ahead_bytes` | 1 byte -> one block (`config.rs:372`) |
| Object-store cache (optional) | **local disk** | `object_store_cache_options` | off; 16 GiB if enabled, 4 MiB parts |

**A default `DbBuilder` installs a working `SplitCache` on its own** (confirmed in `db/builder.rs`: `default_db_cache()` -> `SplitCache::new().with_block_cache(DEFAULT_BLOCK_CACHE_CAPACITY).with_meta_cache(DEFAULT_META_CACHE_CAPACITY)`). Only `withDbCacheDisabled()` sets it to None.

✅ The cache is ON in the published JAR. The caches are `#[cfg]`-gated on the `foyer` and `moka` Cargo features. Verified: `bindings/uniffi/Cargo.toml` says `slatedb = { features = ["all"] }`, and core `slatedb/Cargo.toml` defines `all = [.., "foyer", "moka", ..]`. Core `default` is `["aws","foyer"]`. **So the published `io.slatedb:slatedb-uniffi` JAR has both cache backends compiled in, and `default_db_cache()` installs a working `SplitCache`, foyer-backed by default.** You are on the **cache-ON** line below. Both `newFoyerCache(...)` and `newMokaCache(...)` work if you build a cache yourself.

```
per-DB native footprint (defaults, MiB):
  block 512 + meta 128 + unflushed 1024                     = 1664 MiB (1.63 GiB)  ← the bounded terms
  + active memtable 64 + L0 encodes 280 + compaction ~128    = 2136 MiB (2.09 GiB)  ← peak, what the cgroup sees
  cache OFF (withDbCacheDisabled), same three extra terms     = 1496 MiB (1.46 GiB)
```
The first line is what the settings promise you. The second is what the process holds at peak, because three of those numbers sit outside `max_unflushed_bytes` (§8.1's "TaskManager memory per cell" works out each one). Size your containers from the second line. DBs can share the 640 MiB of cache. The other 1496 MiB belongs to one DB.

### 9.1a Foyer vs Moka, the two block-cache backends

The "block cache" above (`DbCache`) has two implementations, and both are compiled into the published JAR. You can swap one for the other. They cache the same thing: decoded SST blocks plus index and filters, keyed by SST id. They implement the same `DbCache` trait, so the choice between them is an operational one. Take care: this in-memory block cache is a different thing from the object-store disk cache (§9A). §9.1b gives the difference.

| | **Foyer** (`newFoyerCache`) | **Moka** (`newMokaCache`) |
|---|---|---|
| Default? | ✅ **Yes**: `default_db_cache()` is foyer-backed (core `default = ["aws","foyer"]`) | No; opt-in via `DbCache.newMokaCache(...)` |
| Tiering **from Java** | ⚠️ **Memory only.** The uniffi binding exposes `FoyerCacheOptions {maxCapacity, shards}` and constructs the **in-memory** `FoyerCache` (see §9.1b). | **Memory only** |
| Tiering in Rust core | Rust core *also* has `FoyerHybridCache` (memory plus disk NVMe), but slatedb-uniffi 0.14.1 does **not bind** it | n/a |
| Where it came from | written in Rust, built for hybrid caching | a port of Java's Caffeine (W-TinyLFU eviction) |
| Two misses for one key | dedup-aware `fetch`, they share a single load | handled by the trait's default loader |

**Which to pick for Flink:**
- Moka is the Caffeine port. It gives you W-TinyLFU eviction, with `time_to_live` and `time_to_idle` settings. Pick it if you want idle or TTL eviction. `FlinkShardPerBucketParallelE2E` used it, with one shared moka cache per subtask (§16.12).
- Foyer is the default, and from Java it is also memory-only. It is good enough for the usual case: one bounded in-memory block cache per subtask.
- From Java, neither backend touches local disk. The disk tier is a separate Rust type (`FoyerHybridCache`), and the binding does not expose it. To cache on local SSD, use the **object-store disk cache**. It is a different layer, and you set it up through `object_store_cache_options.root_folder`. See §9.1b, §9A, and the verification in §16.21.
- Many DB instances **can share either backend**, and their keys cannot collide (§4.1, §12.7, verified for foyer in §16.20). That is what stops the memory from multiplying by the number of instances.

### 9.1b Two different "disk caches". Keep them apart (⚡ verified §16.20/§16.21)

| | **Foyer BLOCK cache** (`DbCache.newFoyerCache`) | **Object-store cache** (`object_store_cache_options`) |
|---|---|---|
| Layer | Caches **decoded SST blocks/index/filter** (post-parse, in the LSM read path), keyed by `CachedKey{scope_id, sst_id, block_id}` | Caches **raw SST *parts* / bytes** at the object-store boundary (a local mirror of S3 objects) |
| On disk from Java? | ❌ **No**, memory only (`FoyerCacheOptions` has no dir, and `FoyerHybridCache` is unbound) | ✅ **Yes**: set `root_folder` to a path, and SlateDB writes cache part-files there (§16.21: 768 files materialized) |
| How to configure the dir | n/a (no disk tier reachable) | `settings.set("object_store_cache_options.root_folder", "\"/mnt/ssd/slatedb-cache\"")` |
| Can DBs share it? | ✅ Yes. One `DbCache` goes to many `withDbCache(...)` calls, and the keys cannot collide (§16.20) | No. Each DB opens its own, because `root_folder` belongs to one DB (watch the §9A per-DB cap) |
| What it saves you | a second read and a second parse of a hot block | a cold **S3 round trip**, because it serves parts from local SSD |

Java cannot put foyer's cache on disk. Use the **object-store disk cache** and its `root_folder` instead (§9A, §16.21). The two layers do different jobs. The object-store cache saves the S3 fetch. The block cache saves the parse.

### 9.1c Reads fill the cache, and so does the L0 flush (⚡ verified in source, corrected)

The block cache (§9.1a) holds **decoded SST blocks** keyed by `CachedKey{scope_id, sst_id, block_id}`. Unflushed data has no `sst_id`, so it cannot become a cache entry. A record you just wrote comes straight from the memtable (§16.15). For unflushed data, the block cache does nothing.

**Read path** (`reader.rs::build_iterator_sources`):
```
write_batch → active memtable → immutable memtables → segments (L0 SSTs + sorted runs)
   (newest) ──────────────────────────────────────────────────────────────► (oldest)
                                                    └── ONLY this tier consults/populates the block cache
```

⚠️ This section used to say that only reads fill the cache. That was wrong. The L0 flush writes through the cache. `upload_segment_sst` calls `upload_sst(&sst_id, &sst.encoded, true)` (`memtable_flusher/uploader.rs:223`, `write_cache = true`). With that flag, `TableStore::write_sst` inserts every block of the SST and its index (`tablestore.rs:393-409`). Every SST write inserts the filters, whatever the flag says (`:411-416`, `cache_filters` at `:443-452`). This was checked against the 0.14.1 tag, and not only against the working tree.

Which writers fill what:

| Write | Blocks cached | Index cached | Filters cached |
|---|---|---|---|
| L0 flush (memtable -> SST) | ✅ (`uploader.rs:223`) | ✅ | ✅ |
| WAL SST | ❌ (`wal_buffer.rs:385` passes `false`) | ❌ | ✅ |
| Compaction output | ❌ (`EncodedSsTableWriter::close`, `tablestore.rs:1183-1185`) | ❌ | ✅ |
| Read miss | ✅ if `cache_blocks` (`tablestore.rs:942-959`) | ✅ | ✅ |

```
put ─► memtable (in-memory; served directly on read — NOT cached)
        │  memtable flush at the checkpoint barrier (§6.3/§16.2)
        ▼
      L0 SST in object storage ──► cache.insert(block, index, filters)  ◄── cached HERE, on write
        │
        │  a block that was never written by this handle (compaction output,
        │  a clone's inherited SSTs) reaches the cache only via a read:
        ▼
      object-store GET → decode block → cache.insert(CachedKey, block)
```
Point-gets go through `fetch_block`, where two misses for the same block share one load (`tablestore.rs:846`). A read that spans several blocks groups the uncached ones into one GET per run of adjacent blocks (`tablestore.rs:952`).

**Three results of this for Flink:**
- **`cache_blocks` applies to one read** (`ReadOptions.setCacheBlocks(false)`). A bulk scan can skip the cache, so that it does not evict the blocks your point-gets need. Compaction already passes false, with the comment "don't clobber the cache" (`compactor_executor.rs:345`).
- A checkpoint barrier flush warms the cache. The freeze puts decoded blocks into it, so the keys you just wrote stay hot. Each barrier pushes up to one L0 SST of blocks through the cache, and that evicts the same amount of what the reads were using. On a small cache that many DBs share, the flush and the read path compete for the same space.
- A rescale clone starts cold. It inherits SSTs that this handle never wrote, and its new `DbCacheWrapper` gets a new `scope_id` (`db_cache/mod.rs:611`). So this handle sees nothing, even in a shared pool. `Db.warmSst(ssTableId, List<CacheTarget>)` exists, but you must call it yourself. Expect a burst of slow reads after every rescale restore (§17.2).

### 9.2 No Flink memory section fits this memory

- ❌ Not JVM Heap. The memory is native, and GC never sees it.
- ❌ Not Managed Memory. `useManagedMemory()` returns `false` (`SlateDbStateBackend.java:245`). RocksDB gets managed memory because it accepts a `WriteBufferManager` and a shared `LRUCache`, which Flink builds from its own segments and passes in. SlateDB's equivalents (`max_unflushed_bytes`, `DbCache`) are sized by SlateDB's own settings and allocated by Rust. Flink cannot give SlateDB a budget, and it cannot see what SlateDB took.
- ❌ Not Task Off-Heap. That counts into `-XX:MaxDirectMemorySize` (`TaskExecutorFlinkMemory.java:128`), which controls JVM direct buffers and does not apply to Rust allocations.
- ✅ JVM Overhead. It is the only component that Flink subtracts and nothing more: `totalFlinkMemory = totalProcess - metaspace - overhead` (`ProcessMemoryUtils.java:109-121`). It also stays out of the direct-memory limit. The defaults (`min 192m`, `max 1g`, `fraction 0.10`) are much too small, so set `min` and `max` to your reserve plus some slack. §8.1's "Which Flink memory setting to change" has a worked config per profile.

**The result:** `container RSS = Flink's full budget + SlateDB's native footprint`. The cgroup kills the TaskManager with **no `OutOfMemoryError`, no heap dump, and nothing unusual in the JVM metrics.** You get `exit 137` alone. The one fix is subtraction. Give Flink a smaller budget than the container has, and leave the rest for SlateDB (§9.4 step 1, numbers in §8.1).

### 9.3 OOM risk, spilling, and limits
- The risk is high, and it is silent. Multiply about 2.1 GiB per DB at peak by the number of slots. At 8 slots, that is 17 GiB of native memory that nobody counts.
- SlateDB does not spill to disk when memory runs short. It evicts cache and stalls writes. It never pages its in-memory structures out to local disk.
- You can set limits, and **the limits are soft.** The block cache evicts in the background, so a 512 MiB cache can stay above 512 MiB for a time. `max_unflushed_bytes` holds tighter, and it is still not an instant cap.

### 9.4 Sizing recipe
```
per-DB peak       = max_unflushed_bytes + l0_sst_size_bytes          (active memtable, uncapped)
                  + l0_flush_parallelism × l0_sst_size_bytes × 1.1  (in-flight encodes)
                  + compaction read-ahead                            (0 if compaction is a sidecar)
container reserve = per-DB peak × DBs_per_TM
                  + shared cache pool (block + meta, once per JVM if shared)
                  ×1.25                                              (soft-limit + fragmentation slack)
```
§8.1's "TaskManager memory per cell" has the totals worked out per cell. At Profile A it is 728 MiB per DB plus one 640 MiB pool.

1. Set aside native memory that Flink does not touch. Leave `taskmanager.memory.process.size` at the pod limit, and set `taskmanager.memory.jvm-overhead.min` = `.max` = your reserve plus about 1 GiB for the JVM's own native memory. Overhead is the only component that Flink subtracts without allocating from it and without counting it into `-XX:MaxDirectMemorySize`. Also add `taskmanager.memory.managed.fraction: 0.0`, because nothing here uses managed memory. Do this only together with the pinned overhead. Flink derives managed memory before task heap, so on its own that change only inflates the committed heap (§8.1 "Which Flink memory setting to change"). A smaller Total Flink Memory gets you the same reserve, but it hides the pod size from Flink's own checks.
2. Cut the two largest defaults. Set `max_unflushed_bytes` from 1 GiB to 384 MiB, which is the single largest win. Set the block cache from 512 MiB to a small value, or call `withDbCacheDisabled()` on TaskManagers that run many DBs. ⚠️ Use 384 MiB, and not the 64-128 MiB that this line used to give. The flush pipeline needs `l0_flush_parallelism` x `l0_sst_size_bytes` = 256 MiB in flight. A cap below that saves memory and causes a write stall (§8.1, Profile A). Go below 256 MiB only if you also cut `l0_sst_size_bytes`.
3. Share one `DbCache` across every DB in the JVM (`builder.withDbCache(shared)`, §4.1, verified §16.20). That is the difference between one 640 MiB pool and 640 MiB per DB.
4. Run as few DBs per TaskManager as you can. Use shard-per-bucket, or fewer slots.
5. Watch container RSS directly, and not the JVM metrics. Alert when RSS approaches the cgroup limit, and track cache size and unflushed bytes through SlateDB's metrics recorder.
6. Multiply by **1.25** for soft limits that overshoot and for fragmentation, then check the result with a soak test. That factor is a rule of thumb. Nobody measured it on SlateDB.

### 9.5 GC: what the reserve costs, and what the FFI boundary costs

Three questions get mixed together here. Only one of them is about garbage collection.

The native reserve costs no GC at all. Caches, memtables, and encode buffers are Rust allocations. The collector cannot see them, so it never scans them and never frees them. A `jvm-overhead` raised from 1 GiB to 6 GiB adds no collections. It gives the JVM nothing. It takes memory away from the JVM.

The heap that is left does set the GC pace. The time between young collections is about the young-gen size divided by the allocation rate. The collector takes young gen out of the heap, so `-Xmx` decides the interval. §8.1's table has the four options. The recommended pair gives 8.65 GiB on a 16 GiB pod, above the 7.25 GiB stock default, so young GCs run no more often than they do now.

The FFI boundary does allocate, once per operation. That amount grows with read throughput, and the reserve does not affect it:

| Per | Allocates | Where |
|---|---|---|
| read returning a value | one `byte[]`, sized by the value, copied out of the Rust buffer | `FfiConverterByteArray.java:8-13` |
| async call | a `UniffiFreeingFuture`, a handle-map entry | `UniffiAsyncHelpers.java:48-70`, `:101` |
| poll round per async call | one `CompletableFuture<Byte>`, and `pollUntilReady` recurses on every `POLL_WAKE` | `UniffiAsyncHelpers.java`, `pollUntilReady` |

All of this garbage is short-lived and dies in young gen, which is the cheap kind. It grows with reads per second and with value size. State size and cache size do not affect it. At `max-in-flight-reads: 256` (`SlateDbOptions.java:47-51`), a batch allocates 256 of each, plus one more future per wake round. If this backend ever shows GC pressure, this is the source, and the two controls are `state.backend.slatedb.executor.max-in-flight-reads` and value size. The memory config does not help.

The write path behaves better. `lowerIntoRustBuffer` copies into a Rust-owned buffer from `RustBuffer.alloc` (`FfiConverter.java:37-48`). The copy goes off-heap, and the Java array it came from already belonged to the caller.

⚠️ Phantom references clean up the handles. Every uniffi handle registers a `PhantomReference` with a background daemon thread (`UniffiBackpressureCleaner.java:87-97`, thread at `:27-41`). Phantom references are the most expensive kind for the collector to process, and the handle's native memory stays allocated until the cleaner thread reaches it. Long-lived handles cause no trouble: one `Db`, one `Admin`, and one `ObjectStore` per subtask. Watch `DbIterator`. One iterator per record would queue phantom-reachable objects as fast as the records arrive, and one thread must free them all. The binding reduces this effect. Every `register()` call drains up to 8 pending cleanups inline (`:46-54`), which turns a backlog into slower calls instead of growth without limit. If you close your iterators, the question goes away. `clean()` uses CAS, so a manual close and a GC-triggered close cannot both run (`:100-113`). The backend now does create `DbIterator`s: a `MapState` scan opens one per request and pages 128 entries at a time (§15.7c), and an unfinished scan hands the open iterator back to the executor inside the continuation, so it outlives the request that made it. The executor closes it when the scan reaches the end of the prefix. A caller that stops iterating early leaves one for the cleaner, which is the case this paragraph is about.

GC cannot save you from the container limit. A full GC frees none of SlateDB's memory, and the JVM does not know that the cgroup is nearly full. So nothing runs as a last resort before `exit 137`. That is §9.2's silent OOM, seen from the GC side.

---

## 9A. Local Disk Usage & Contention

SlateDB uses **almost no local disk by default**. Three paths lead to disk. Only one of them matters, and you must turn it on yourself.

| Path | Default | Local disk |
|---|---|---|
| Primary data (SSTs, WAL, manifest) | n/a | **Nothing local.** All of it is in object storage. That is the design. The durable path never touches local disk. |
| Object-store disk cache (`object_store_cache_options`) | **OFF** (`root_folder = None`) | **0 by default.** Set `root_folder`, and it keeps SST parts on local disk instead of reading S3 again. **Java can reach this local-disk cache and no other** (verified §16.21). |
| Foyer hybrid-cache disk tier | not configured | 0, and **the Java binding cannot reach it** in 0.14.1 (`FoyerHybridCache` is unbound; §9.1b). Rust only. |

**Object-store disk cache defaults (verified source):**
```rust
root_folder: None,                    // OFF unless set
max_cache_size_bytes: Some(16 GiB),   // per-DB cap WHEN enabled
part_size_bytes: 4 MiB,
cache_puts: false,
preload_disk_cache_on_startup: None,
scan_interval: Some(3600s),           // hourly rescan to rebuild evictor map
max_open_file_handles: 1000,
```

### Disk competition with other Flink processes
With the default settings, SlateDB writes almost nothing to local disk, so it competes with nothing. With the disk cache on, it does compete. Watch three things:

1. The 16 GiB default cap applies to one DB, so 8 slots give a 128 GiB budget. **Always set `max_cache_size_bytes` yourself.**
2. It competes with everything else that Flink wants disk for: RocksDB SSTs, the checkpoint dir, and `io.tmp.dirs`. If they share a volume, they fight over space and IOPS.
3. The cap is soft. Eviction runs only on the `scan_interval` rescan, which is an hour by default, so usage can stay above the cap between two scans.

### Space in object storage comes back about 15 min after compaction (⚡ verified, §16.13)
Compaction removes old SSTs from the manifest, but it does not delete the files. A background GC deletes the orphans later. A hardcoded 900s compactor checkpoint holds the deletion up. `min_age` does not (§16.13). So steady-state usage is the live state plus about 15 minutes of orphans. Java cannot change the 900s.

### Recommendations
- Leave the disk cache off. The in-memory block cache already serves hot reads. Turn the disk cache on only after you measure cold-read S3 latency and find a problem.
- If you turn it on, set `max_cache_size_bytes` yourself, and put `root_folder` on a **different volume** from RocksDB and from Flink's tmp and checkpoint dirs.
- Disk contention does the most damage in the hybrid design (§13). Use separate volumes there, or leave the disk cache off.
- A standalone compactor (§7) runs on its own host, so its disk cache never touches the TaskManager's disk.

> §15.6 compares the SlateDB, ForSt, and Cobble disk layouts side by side, including recovery and restore behavior.

---

## 10. Configuration Reference

### SlateDB (via `Settings.set("<dotted.key>", "<value>")`)

Values are **JSON**, so strings and enums need quotation marks inside the string (§16.11). §8.1 has the values per cell.
```
l0_max_ssts_per_key            = 24          # raise from 8 to survive bursts
l0_max_ssts                    = 24
max_unflushed_bytes            = 402653184   # 384 MiB (from 1 GiB); see §8.1 before going lower
l0_sst_size_bytes              = 67108864    # 64 MiB — a cap on SST size, never a minimum
flush_interval                 = "100ms"     # quoted: humantime string
manifest_poll_interval         = "1s"        # the writer's only way out of an L0 stall
compression_codec              = "Zstd"      # PascalCase, quoted (§16.22)
compactor_options.worker       = null        # coordinator stays local, merging moves out
compactor_options              = null        # both roles move out (§7.1a)
compactor_options.poll_interval              = "1s"  # lower toward 1s for faster reaction
compactor_options.max_concurrent_compactions = 2      # lower if embedded
compactor_options.scheduler_options.min_compaction_sources = "8"   # ⚠️ quoted: HashMap<String,String>
compactor_options.scheduler_options.max_compaction_sources = "16"  # ⚠️ likewise
compactor_options.worker.max_concurrent_compactions = 2   # halves the embedded read-ahead ceiling (§8.1)
compactor_options.worker.bytes_to_fetch             = 1048576  # 1 MiB, down from 2 MiB
garbage_collector_options      = null        # also Some() by default; also runs on TM threads
object_store_cache_options.root_folder = "/mnt/ssd/slatedb-cache"  # optional local disk read cache
```
`Settings.set` walks the dotted path through the serialized JSON, and it creates each missing level as it goes (`bindings/uniffi/src/settings.rs:130-167`). So a nested key works even when its parent is `null`.
The builder has two more settings: `withDbCacheDisabled()` and `withDbCache(cache)` with an explicit `max_capacity`.

### Flink TaskManager (`flink-conf` / config)
```
taskmanager.memory.process.size          = <pod limit>   # keep it equal to the pod; don't understate it
taskmanager.memory.jvm-overhead.min      = <reserve + ~1g>   # set min = max; this is THE reserve knob
taskmanager.memory.jvm-overhead.max      = <same value>      # the 192m/1g/0.10 defaults are far too small
taskmanager.memory.managed.fraction      = 0.0           # nothing uses it here; only WITH the pin above (§8.1)
# NOT taskmanager.memory.task.off-heap.size: it counts into -XX:MaxDirectMemorySize and only controls JVM buffers
```

---

## 11. Risks Summary

| Risk | Severity | What to do about it |
|---|---|---|
| **The object store MUST support conditional writes (VERIFIED, RFC 0001 + txn-obj source):** manifest CAS and single-writer fencing need `put_if_not_exists` or `If-Match`. S3 got this only in Aug 2024, and some S3-compatible stores still do not have it | **High (decides whether you can adopt it)** | Check that your store supports conditional PUT, or use the DynamoDB or MySQL txn-store fallback. **The PoC never tested this. It used only `file://` and `memory://`** (§17.1) |
| **Nobody manages the detached-checkpoint lifecycle (RFC 0004/0005).** If the SlateDB checkpoint expires before the Flink checkpoint that points at it, nobody can restore that state. If you give it no expiry, SSTs and manifests collect forever | **High, and the backend of §15.7d now handles it** | Use `lifetime=None` (or `refreshCheckpoint`), so that the SlateDB checkpoint outlives the retained Flink checkpoint. Then `deleteCheckpoint` on the previous one, and retire old clone generations (§17.2). The backend defaults to unbounded, refreshes a finite lifetime from `notifyCheckpointComplete`, deletes on subsume and abort, and sweeps the pins a crash orphans (§15.7d). Savepoints and `state.checkpoints.num-retained` above 1 are handled too now (§15.7d): a savepoint never enters the pending/completed accounting a checkpoint does, so a later checkpoint's completion cannot unpin it, and the sweep keeps the newest `num-retained` pins rather than only the single newest. Retiring the generation directories still needs a store lifecycle rule |
| The container gets OOM-killed with no warning, because nobody counts the native memory | **High** | Use §9.4's reserve, the trimmed settings, and RSS monitoring. ⚡ `max_unflushed_bytes` does not cover everything. The active memtable, the in-flight L0 encodes, and the compaction read-ahead all sit outside it, so the peak is about 2.1 GiB per DB against the 1.66 GiB that the settings suggest (§8.1, §9.1) |
| Compaction falls behind, writes stall, and the checkpoint times out | **High** | Raise `l0_max_ssts_per_key`, run the compactor as a sidecar, and lower `poll_interval`. §8.1 has values per throughput, and the `min_compaction_sources + p x L` inequality that they satisfy |
| **Exactly-once: a reopened writer brings back post-barrier WAL (VERIFIED, `fence.rs`), and clone-restore fixes it (VERIFIED safe, `clone.rs`)** | **High (the mechanism works now)** | **On restore, always clone from the pinned checkpoint. Never reopen the writer alone** (§6.6). The alternatives are to write only what is safe to repeat, or to use only `merge`. Both the reader-pinned and the single-source clone path leave post-checkpoint WAL out, as confirmed in §12.8 |
| **Failover leaves a window where a zombie writer keeps writing until its next CAS fails (VERIFIED, manifest RFC)** | **High** | The pinned-checkpoint restore above is the only thing that stops it. Tied to §12.8 |
| **The on-disk and manifest formats are pre-1.0** (0.14.1), so a format change can make checkpointed state unreadable after an upgrade | **High (operational)** | Pin the exact SlateDB version, plan a state migration for every upgrade, and remember that you cannot go back down |
| **Not in production yet.** SlateDB behind Flink has run only as a shadow deployment (§16.26). That run has already found four bugs in the hand-written pieces: same-key write reordering, common-pool stalls, checkpoints that did not wait for in-flight writes, and a generation sweep that broke scale-up restores (§16.26) | **High** | Soak-test it before you trust it. The §13 hybrid was built and rejected in that module, so do not expect it to lower the risk |
| **S3 tail latency times out checkpoints on blocking reads.** The p99 and p999 run from hundreds of ms to seconds. The median does not | **High** | Keep reads off the cold tail, use the async path, set a generous checkpoint timeout, and benchmark before you commit |
| **Nobody has modeled the S3 request cost:** N manifest polls per 5s, plus compaction, plus a GET per miss | Med-High | Modeled now: about 7.9 req/s per idle DB, mostly LIST, about $40/mo/DB at list price (§8.1), and the rate itself was later measured at 8.0 (§16.23). It is still list price on paper and not a bill. Closing an idle shard takes it to zero (§16.23) |
| Downscale copies bytes, and clone chains need GC | Med | Use shard-per-bucket, a GC that follows references, and compaction from time to time |
| Flink's internal APIs change under you (`KeyGroupRangeAssignment`) | Med | Pin the Flink version, and treat it as an operational concern, because the API is not `@Public` |
| You must write the async-state mailbox machinery | Med | If you reach this point, look at ForSt again |
| Features are Rust-only or still on the roadmap (DB split and merge) | Low | Do not design around something that exists only in an RFC. ⚡ Distributed compaction **ships**. It is not roadmap. §7.1 verifies both the protocol and the CLI |
| **[Hybrid]** Data loss, if you clear hot before the cold write is durable | **High** | Write cold first, then clear hot (§13.4) |
| **[Hybrid]** A cold miss blocks the task thread, and the checkpoint times out | **High** | Make sure that reads almost never touch the cold tail. If you need the async mailbox path (§13.6), your tier boundary is in the wrong place |
| **[Hybrid]** The two tiers disagree about the owner of a key after a rescale | **High** | Use the same `maxParallelism` and the same key groups in both tiers (§13.5) |
| **[Hybrid]** Too many timers, because each key gets its own demotion timer | Med | Group them into time-bucket timers (§13.7) |

---

## 12. Open Questions (verify before building)

1. ~~**Java accessor names**~~ ✅ **ANSWERED.** See §5A. One piece is left: the exact way to build a `CloneSourceSpec` in Java, with a Record or with a constructor. Check the JAR.
2. ~~**Cache feature flags in the published JAR**~~ ✅ **ANSWERED.** The JAR ships with the cache on, which gives about 2.1 GiB per DB at peak with the defaults. See §9.1.
3. **`with_compactor_builder` in the Java binding:** it exists in the Rust. Nobody has checked whether the build exports it to Java. It is probably Rust only.
4. **Building an `Admin` from Java:** `AdminBuilder(path, store).build()` is sync, as confirmed at the Rust export level. Confirm the exact generated Java signature.
5. **The 1.25 fragmentation factor:** it is a rule of thumb for native allocators. Nobody measured it on SlateDB. Check it with a soak test on a real workload.
6. ~~**How a standalone compactor and a live writer fence each other:**~~ ✅ **ANSWERED.** The `.compactions` claim protocol ships: statuses at `compactor_state.rs:246`, the worker's CAS claim at `compaction_worker.rs:331`, the coordinator's heartbeat reclaim at `compactor.rs:734`. Many workers per DB are safe. Many coordinators fence the loser and kill its DB handle (§7.1b). Nobody has tested this under real concurrency (§11).
8. ~~**SHOWSTOPPER: does clone-from-checkpoint leave out the WAL?**~~ ✅ **ANSWERED, and it is safe.** The clone reads the parent manifest at `checkpoint.manifest_id`, and `copy_wal_ssts` copies only the WAL inside the checkpoint's state. Post-checkpoint WALs stay out. So an exactly-once restore that clones from a pinned checkpoint works. Three loose ends are left, and none of them blocks you. (a) No test plants a post-checkpoint WAL and asserts that the clone excludes it. (b) The behavior depends on `create_checkpoint` snapshotting `next_wal_sst_id` correctly. (c) The clean WAL-copy path runs only when `clone_sources.len() == 1`, so a multi-source merge can behave differently.
9. **Fencing timing on failover:** a zombie writer can keep writing until its next CAS fails, which is confirmed. Detection happens at write time. Work out the worst-case window against your Flink failover timing. Only a pinned-checkpoint restore closes it (§6.6, tied to #8).
10. **Latency and S3-cost benchmark:** nobody measured either. "ms reads" is the optimistic median, and the p99 and p999 are much worse. Benchmark the real read latency, including the tail, and model the S3 request cost under a representative load, before you commit.
11. **⚠️ Does your object store support conditional writes? Check this first (§17.1).** Manifest CAS and single-writer fencing need `put_if_not_exists` or `If-Match` (VERIFIED in the txn-obj source). Confirm that your **exact** store and endpoint support conditional PUT. AWS S3 has it only since Aug 2024, and some S3-compatible stores do not. The PoC never touched this. It used only `file://` and `memory://`. If your store cannot do conditional writes, you need the DynamoDB or MySQL txn-store fallback (RFC 0001). Also check whether the 0.14.1 binding exposes that path at all.
12. ~~**Detached-checkpoint lifetime against Flink's retention (§17.2):**~~ ✅ **ANSWERED, and built.** `refreshCheckpoint(id, lifetimeMs)` moves `expireTimeSecs` forward by a full lifetime and `null` makes it unbounded; `deleteCheckpoint` is idempotent; `listCheckpoints` takes a name filter and not a path, so a naming convention is what makes a sweep safe. The protocol is in §15.7d: unbounded by default, refresh from `notifyCheckpointComplete` under a rate limit, delete on subsume and abort, and sweep the pins a crash orphans. What is still open is the generation directories, because nothing in the binding deletes a database or lists a prefix.

7. ~~**Do shared-cache keys collide?**~~ ✅ **ANSWERED. Sharing is safe.** Every `Db` gets its own `scope_id` through `DbCacheWrapper`, so one `DbCache` across all N/P shards is correct (§4.1). Verified in the source and by running it (§16.12, §16.20).

---

## 13. Hybrid Tiered State: RocksDB (hot) + SlateDB (cold)

Keep the **hot working set in RocksDB**, where reads take microseconds and Flink does all the work, and **push the cold tail into SlateDB**. Then every difficult part of §1 to §9 applies only to data that almost nobody reads.

The difficult part is this: **two state stores with different checkpoint and rescale lifecycles must agree with each other across a failure.**

### 13.1 What decides the tier of a key

- **(A) The time since the last access.** Demote a key that nobody touched for the tier window, say a day. The whole value of the key moves. **The design below uses this rule.**
- **(B) Event time inside one key.** Split the value of a single key across tiers by time range. This is much more work, and it is not designed here.

### 13.2 Two architectures

**Pattern 1: write to both stores. SlateDB holds the truth, and RocksDB is a TTL cache.**
Every write goes to both stores. A read checks RocksDB first, then falls through to SlateDB on a miss.
- ✅ Consistency is easy, because SlateDB always holds everything.
- ❌ It offloads almost nothing. Every write pays for the S3 write and risks the §8 stall.

**Pattern 2: true tiering with demotion.**
RocksDB holds the hot keys and nothing more. Data ages out into SlateDB.
- ✅ A true offload. You write to S3 only when a key is demoted, and RocksDB stays small.
- ❌ You own the move from hot to cold, and you keep two checkpoint lifecycles consistent.

**Recommendation:** start with Pattern 1 if you can afford to write everything twice. Take Pattern 2 only if the S3 writes that you save are worth the extra work. The design below is Pattern 2.

⚠️ **Result from the module (§16.26):** it built a Pattern 1 variant (a RocksDB read cache with an async lookup on a miss), measured it, and removed it as too complicated for what it saved. It now reads SlateDB on every event. Try SlateDB alone, with the block cache and the disk cache (§9.1), before you build either pattern.

### 13.3 Pattern 2 skeleton

```java
public class TieredStateFn extends KeyedProcessFunction<String, Event, Out>
        implements CheckpointedFunction {

    // HOT — normal Flink managed state (RocksDB). Checkpointed & rescaled by Flink for free.
    private transient ValueState<byte[]> hot;
    private transient ValueState<Long>   lastAccessMs;

    // COLD — SlateDB, per §5/§6 (shard-per-bucket preferred), key-group-prefixed.
    private transient Db    cold;
    private transient Admin admin;

    public void processElement(Event e, Context ctx, Collector<Out> out) throws Exception {
        byte[] v = hot.value();
        if (v == null) {
            v = await(cold.get(coldKey(ctx.getCurrentKey())));   // COLD miss → BLOCKING ms read (§13.6)
            // optional promotion: re-warm frequently-read cold keys back into hot
        }
        byte[] nv = update(v, e);
        hot.update(nv);
        lastAccessMs.update(ctx.timerService().currentProcessingTime());
        ctx.timerService().registerEventTimeTimer(alignToBucket(ctx.timestamp() + ONE_DAY)); // §13.7
        out.collect(project(nv));
    }

    public void onTimer(long ts, OnTimerContext ctx, Collector<Out> out) throws Exception {
        byte[] v = hot.value();
        if (v == null) return;                                   // already demoted/deleted
        if (touchedWithin(lastAccessMs.value(), ONE_DAY)) {      // touched again → keep hot
            ctx.timerService().registerEventTimeTimer(alignToBucket(ts + ONE_DAY));
            return;
        }
        // ---- DEMOTION: THE ORDER OF THESE TWO LINES MATTERS (§13.4) ----
        await(cold.put(coldKey(ctx.getCurrentKey()), v));        // 1. write COLD, durably, FIRST
        hot.clear(); lastAccessMs.clear();                       // 2. ONLY THEN clear HOT
    }

    public void snapshotState(FunctionSnapshotContext c) throws Exception {
        await(cold.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE)));  // §16: MEMTABLE flush, not flush() — else manifest omits data
        String cpId = await(admin.createDetachedCheckpoint(opts)).id();   // id is a String
        // record (dbPath, cpId, keyGroupRange) in UNION operator list state (§6.3)
    }
}
```

### 13.4 Consistency contract (the part that hurts if you skip it)

Both tiers checkpoint at the **same Flink barrier**, but they produce separate artifacts. One rule must hold:

> **At every barrier: `hot ∪ cold` covers all live data, and if a key is in `hot`, hot is the truth.**

Three things keep that rule true:
1. Write cold before you clear hot. Do not call `hot.clear()` until the SlateDB write is durable. If you clear first and then crash, the data is gone.
2. Hot wins on a read. Read RocksDB first, and fall through to SlateDB only on a miss.
3. Keep SlateDB's checkpoint id in Flink state, so that both tiers come back to the same point.

The ordering is enough, because Flink runs `onTimer()` and `processElement()` one at a time, and it snapshots on record boundaries. Barriers never pass records. So `onTimer` finishes, and no barrier can land between `cold.put()` and `hot.clear()`. At any barrier, a key is fully before the demotion or fully after it, and never half way.

> **The fine print:** Flink's guarantee covers `hot.clear()`. It does not cover `cold.put()`, which is a side effect outside Flink. After a recovery you can hold a duplicate: the restored hot value and a cold copy. The hot-wins rule hides it. So you get **at-least-once, deduplicated by hot-wins**. You do not get exactly-once for free.

### 13.5 Rescale: the tiers must agree on the owner of a key

- Hot (RocksDB): Flink rescales it for you.
- Cold (SlateDB): you rescale it yourself, as in §6.4.
- Both tiers must use the same key groups and the same `maxParallelism`. This is the most important part of the cross-tier design. Shard-per-bucket, where each bucket is a key-group range, matches Flink's redistribution on its own, and it makes the cold rescale copy nothing (§4).

### 13.6 The blocking read, and the async mailbox way around it

A hot miss that calls `await(cold.get(...))` parks Flink's task thread for the whole S3 round trip:
- On cold misses, the throughput per subtask falls to about `1 / S3-latency`.
- Nothing processes barriers while the thread is parked, so checkpoints stall or time out.

This is acceptable **only if cold misses are truly rare**. If you read cold often, you need a path that does not block:

> **Flink 2.3:** use the built-in async state (`enableAsyncState()`, `asyncValue()`, and the rest). The framework runs the mailbox and the continuations for you. Async state was built for Flink-managed state, which means ForSt. So on 2.3, ForSt can remove the need for this whole hand-built design (§0).
>
> **Flink 1.20:** there is no async state API. A cold read that does not block needs a **custom operator**:
> - **`AbstractStreamOperator<Out>`** (V1): implement `YieldingOperator`, and keep the `MailboxExecutor` that `setMailboxExecutor` gives you, because there is no getter.
> - **`AbstractStreamOperatorV2<Out>`** (V2): use `StreamOperatorParameters.getMailboxExecutor()`. This is the simpler route on 1.20.
>
> Both operators sit below a ProcessFunction. On 1.20 they are your only non-blocking option.

How it works (custom operator on 1.20; on 2.3 use `enableAsyncState()` instead):
1. On a hot miss, **do not `await`.** Call `cold.get(key)`, which returns a `CompletableFuture` at once, then return from `processElement` and emit nothing. The task thread stays free.
2. The future completes off the task thread (in the 0.17.0 binding, on `ForkJoinPool.commonPool()` unless you pass an `Executor`, §5.1), and **you must not touch Flink state from there**, because only the task thread may do it. So put the continuation on the operator's **`MailboxExecutor`**, which is the queue that the task thread drains between records. `AsyncWaitOperator` uses the same mechanism:

```java
// Custom operator on 1.20. Mailbox from StreamOperatorParameters (V2) or setMailboxExecutor (V1) — NOT RuntimeContext.
private final MailboxExecutor mailbox;   // V2: params.getMailboxExecutor() in ctor; V1: captured in setMailboxExecutor()

// on hot miss:
cold.get(coldKey(key)).whenComplete((val, err) ->
    mailbox.execute(() -> {                  // runs ON the task thread, serialized with processElement/onTimer
        byte[] nv = update(val, e);
        hot.update(nv);                        // legal here
        out.collect(new StreamRecord<>(project(nv)));   // emit deferred result
    }, "cold-read-continuation"));
```

Mailbox continuations run one at a time, in sequence with elements, timers, and barriers, so §13.4 still holds.

**The difficult part:** you must drain every in-flight `cold.get` continuation before the snapshot finishes. Override `prepareSnapshotPreBarrier` or `snapshotState`, and block until the pending futures complete. You must also cap the number of requests in flight. To get all of this right, you write Flink 2.0's async state framework yourself.

Rule of thumb:
- If cold reads are rare, on either version, use a blocking `await` inside a `KeyedProcessFunction` and skip the async work.
- If cold reads are frequent on 1.20, take the custom-operator mailbox path, or move the tier boundary.
- If cold reads are frequent on 2.3, use **ForSt** through `enableAsyncState()` (§0). A hand-built SlateDB cold tier is worth the work mostly on 1.20.

### 13.7 Problems that appear only in the hybrid

- TTL gives you nothing to attach demotion to. Flink's State TTL deletes the value. It never gives the value to you. **Timers are the only way to demote.** If you set a hot-state TTL as a safety net, make it longer than the demotion window.
- Timers multiply. One timer per key means millions of timers. **Group them into time buckets** (`alignToBucket`).
- Two checkpoints give you two things that can fail. Budget the `snapshotState` time against the checkpoint timeout.
- The memory adds up: RocksDB's managed memory plus SlateDB's native memory, which nobody counts (§9). Size the TaskManager for both.
- Demoted data still needs GC, and clone-chain SSTs need a GC that follows references (§6.5).

### 13.8 Where these claims come from
`onTimer` and `processElement` running one at a time: the Flink 1.20 and 2.3 docs. TTL giving you no callback: the 1.20 State docs. Snapshots landing on record boundaries: the stateful-stream-processing docs. `MailboxExecutor` on 1.20: V1 through `YieldingOperator.setMailboxExecutor` (`@Internal`), and V2 through `StreamOperatorParameters.getMailboxExecutor()` (`@Experimental`). Neither version puts it on `RuntimeContext`.

---

## 14. Resharding & Changing Bucket Size

A change to the bucket size is a change to N, the shard count. That is a state migration, and not a config change. The cost of it depends on one decision that you make long before you reshard (§14.1).

**Two terms that people mix up:**
- **Bucket size** = the key groups per shard. You can change it. §14.1 makes the change free, and §14.3 does it offline.
- **`maxParallelism`** = the number of key groups. **Pick a generous number once, and never change it**, because a change rehashes every key. The key group is the unit that never moves. Resharding only redraws the bucket boundaries over the key groups.


```
  "Change bucket size" (key groups per shard, = N). Cost is decided by ONE design
  choice: is bucket size PHYSICAL (baked into DBs) or LOGICAL (a routing knob)?

  maxParallelism = 32768 key groups  ── the fixed atomic unit, never changes ──

╔══════════════════════════════════════════════════════════════════════════════════════╗
║  [BEST] §14.1  FINE-FIXED PHYSICAL SHARDS  →  bucket size = LOGICAL grouping         ║
╟──────────────────────────────────────────────────────────────────────────────────────╢
║   physical layer (chosen ONCE, immutable): 512 small SlateDBs                        ║
║     shard0  shard1  shard2  …  shard511      (each = 64 key groups, fixed)           ║
║        └── each physical shard = a fixed slice of key groups, NEVER re-split         ║
║                                                                                      ║
║   bucket size = how many shards a subtask opens (a MAP, not a layout):               ║
║     before  P=4 :  s0={0..127}  s1={128..255}  s2=…  s3=…   (128 shards each)        ║
║     after   P=8 :  s0={0..63}   s1={64..127}   …            (64 shards each)         ║
║                    ▲ recompute shard→subtask map, re-open. NO data moved.            ║
║   → "change bucket size" == rescale (§16.18): re-map + restart. ~ZERO cost.          ║
╚══════════════════════════════════════════════════════════════════════════════════════╝

┌──────────────────────────────────────────────────────────────────────────────────────┐
│  [COST] §14.3  COARSE PHYSICAL SHARDS  →  bucket size BAKED IN  → offline reshard    │
├──────────────────────────────────────────────────────────────────────────────────────┤
│   physical layer = the buckets themselves (e.g. 4 big DBs = 4 buckets)               │
│     dbA[0..8191]  dbB[8192..16383]  dbC[…]  dbD[…]                                   │
│                                                                                      │
│   to change bucket size you must PHYSICALLY split/merge DBs (a migration):           │
│     1. Flink savepoint (quiesce)     4. rewrite shard map                            │
│     2. detached checkpoint / shard   5. restore against new map                      │
│     3. SPLIT = clone+projection       6. reference-aware GC (§6.5)                   │
│        MERGE = union (§16.17)          !! storage transiently GROWS (shared          │
│                                          SSTs until child compaction, §14.2)         │
│   → maintenance window, real byte movement on merge, no range-delete to prune        │
└──────────────────────────────────────────────────────────────────────────────────────┘

  RULE: resharding only redraws bucket boundaries OVER key groups — it never cuts
  a key group in half. So pick many small shards + a high maxParallelism NOW.
```

### 14.1 Recommended: separate the *logical shard* from the *physical DB*, and resharding costs nothing

Pick **many small physical shards once**, say 512 to 1024, and never split them again. Then "bucket size" means one thing: the number of physical shards that a subtask opens.

- To change the bucket size, change the shard-to-subtask map. No data moves. It is the same operation as a rescale (§4).
- Flink, RocksDB, and ForSt work this way inside. The key group is a small fixed unit, and a change in parallelism regroups the key groups.
- **The cost:** many small DBs bring the N/P overhead of §4.1. Keep it down with a shared cache, sidecar compaction (§7), and a smaller `max_unflushed_bytes`.

### 14.2 Split and merge primitives: what ships today

- ❌ **No native DB split or merge.** Both are "under development."
- ✅ Clone with projection is the split tool. The projection sits on `CloneSourceSpec.projection_range: Option<KeyRange>`. It hides the keys outside the range. The clone still points at the whole SSTs of the parent. Storage shrinks only after compaction rewrites the in-range data. **Expect storage to grow for a time after a split.**
- ✅ **Scan-copy is the merge tool**, and the fallback for a split: `scan(KeyRange)` each source, then `put` into the target DB.

### 14.3 Offline physical-reshard procedure (use it only if you did not follow §14.1 and a physical shard is now too large or too small)

This procedure needs a maintenance window:
1. Take a Flink savepoint. It stops the job, so no writes are in flight.
2. Make a detached checkpoint per physical shard (`admin.createDetachedCheckpoint`), and record the UUIDs.
3. To split a shard, take two clones from the same checkpoint. Give each clone a `CloneSourceSpec` with `withCheckpoint(path, uuid)` **and** a `projection_range` `KeyRange` for the key-group byte range of one half. That gives you two new DBs.
   To merge shards, `scan` the key-group range of each source, and `put` the data into one new DB.
4. Rewrite the shard map (key group to physical DB to subtask), and store it as job config or in union operator state.
5. Restore from the savepoint against the new shard map. Each subtask opens the DBs that it now owns.
6. GC the old DBs, but check the references first (§6.5). After a split, both children still point at the parent's SSTs until they compact. Do not delete early, and expect the storage increase from §14.2.

### 14.4 Decision

| Approach | Reshard cost | When |
|---|---|---|
| **Many small fixed shards, where a bucket is a group of them (§14.1)** | **almost zero** (a re-map, like a rescale) | ✅ **Default. Pick many small shards once, and never split them again.** |
| Few large shards, split later (§14.3) | offline: savepoint -> clone or scan-copy -> restore -> GC | Only if you chose the shard count wrong. It needs a window and real work |

### 14.5 Where these claims come from
`KeyRange` fields: `bindings/uniffi/src/types.rs`. Projection on `CloneSourceSpec`: the binding types and docs.rs. A clone that points at the whole SSTs of the parent: the clones design doc. No built-in split or merge: the README feature list.

---

## 15. Gap Analysis: SlateDB vs the RocksDB State Backend

SlateDB has every engine feature that a drop-in RocksDB replacement needs. Two other things block it: **the speed, and the shape of the execution model**. Most of the missing work is the Flink integration layer. §15.5 does this analysis again for a Flink 2.0-and-later target, where the execution-model problem mostly goes away.

### 15.1 What Flink's RocksDB backend relies on, vs SlateDB

| # | RocksDB capability Flink uses | SlateDB status | Blocking? |
|---|---|---|---|
| **1** | **Synchronous µs point reads**: `ValueState.value()` returns immediately | ❌ reads are **remote and take ms** | **THE blocker on 1.20** (§15.2). On **2.0 and later** the SPI is batch-async, and the problem stops being structural (§15.5) |
| **2** | **Range delete** (`deleteRange`): clears MapState, window, and namespace state, **and** clips key groups on a rescale | ❌ **absent.** Single-key delete only ("under development") | **Low to Medium** (downgraded, §15.5): the *own* async `MapState.clear()` of ForSt also scans and then deletes instead of using `deleteRange`, and `projectionRange` does the rescale clipping (§16.17). You lose throughput on wide clears, and you keep the ability to do them (§5.5) |
| **3** | **Compaction filter** for background TTL state cleanup | ⚠️ It exists in the Rust engine (`CompactionFilter` and `CompactionFilterSupplier`, RFC 0017; built-in TTL filter RFC 0003). The Java and UniFFI binding does **NOT expose it** (`DbBuilder` has no `with_compaction_filter_supplier`) | **High** for a binding-based backend |
| **4** | **SST ingest and bulk load** (`IngestExternalFile`): a RocksDB rescale ingests and clips | ❌ Absent. Use scan-copy. `clone` covers the pickup of a base DB (§6.4) | Medium |
| **5** | **Column families**: Flink uses one CF per state descriptor | ❌ None. Pack them all into one DB behind a `stateId` key prefix (§6.1) | Low (the workaround is clean) |
| 6 | Prefix and range iteration (MapState, key enumeration) | ✅ `scan` and `scan_prefix` | not a gap |
| 7 | Merge operator | ✅ `merge` (in the binding) | not a gap |
| 8 | Atomic write batch, snapshots, transactions | ✅ `write(WriteBatch)`, `snapshot`, `begin` | not a gap |

### 15.2 Why #1 is not a SlateDB feature gap

Flink's state-backend contract is synchronous. A synchronous API on top of millisecond remote reads blocks the task thread, and the throughput falls to almost nothing. Flink's **async state framework** (`StateFuture`, `enableAsyncState()`) fixes this. It exists only in Flink 2.0 and later, and ForSt connects to it. The missing piece is the integration, and not an engine feature.

### 15.3 The short answer

With Flink 2.0 or later and its async state framework, SlateDB still lacks three things:
1. **`deleteRange`**, and it matters less than we thought. The own `MapState.clear()` of ForSt also scans and then deletes, and `projectionRange` does the clipping that a rescale needs (§16.17). The gap costs **throughput on wide clears** and nothing more.
2. **TTL is weaker than it looks (§17.6, verified by running it).** `putWithOptions(PutOptions{ttl})` is bound, but SlateDB TTL does NOT filter on read. A `get` after the expiry still returns the value. Values disappear only when compaction merges them away. So SlateDB TTL cannot replace Flink State TTL. It also reads the wall clock only, and you cannot inject a `clock`. Your own compaction filters (RFC 0017) are unbound and compiled off.
3. *(useful, and not necessary)* Column families, because the key prefix works (§6.1), and SST ingest, because clone plus scan-copy works (§6.4).

**The larger point:** most of the missing work is the Flink integration layer. On **1.20** you cannot get a drop-in replacement. Use hybrid tiering (§13). **For 2.0 and later, see §15.5.**

### 15.4 Where these claims come from
The compaction filter in Rust but not in the binding: RFC 0017 and 0003, `builder.rs`. No range delete: §5. Async state in Flink 2.0 and later only: §0.

### 15.5 If you target Flink 2.0 and later only

This section comes from the Flink 2.3.0 sources and all of ForSt (108 files, 23,934 lines). If you drop 1.20, the work changes shape. The interface gets smaller, the difficult part becomes one method, and that method takes batches. §16.14 measured that shape as the fast one.

The interface is smaller. `AsyncKeyedStateBackend<K>` has ten methods, and `ForStKeyedStateBackend` covers them in 665 lines. Five items from 1.20 are gone: `getKeys`, `getKeysAndNamespaces`, `numKeyValueStateEntries`, `savepoint()`, and `setCurrentKey` with `InternalKeyContext`. Flink gives you the state classes (`state/v2/Abstract{Value,List,Map,...}State`), and they only call `handleRequest(TYPE, payload)`.

The real work is `createStateExecutor()`, and it takes batches. `StateExecutor` is one line that extends `AsyncExecutor<StateRequest>`:

```java
CompletableFuture<Void> executeBatchRequests(AsyncRequestContainer<REQUEST> container);
AsyncRequestContainer<REQUEST> createRequestContainer();
void executeRequestSync(REQUEST asyncRequest);
boolean fullyLoaded();
void shutdown();
```

`ExecutionOptions` defaults: `execution.async-state.active-buffer-size` = **1000**, `total-buffer-size` = **6000**, `active-buffer-timeout` = **1000 ms**. The framework gives you up to a thousand state accesses per call, with six thousand records in flight.

§16.14 measured that access pattern as the fast one: a serial `await(get)` gives 43.9 µs/op (23k/s), and 256 gets in flight give 10.3 µs/op (97k/s). SlateDB has no `multiGet` (§5.2). So where ForSt calls `db.multiGetAsList`, you start N `CompletableFuture` gets and `allOf` them, which is the pipelined column. **On 2.0 and later, §15.2's "THE blocker" stops being a mismatch in the design. It becomes a throughput number that you tune** with the buffer size and the read parallelism. The whole request and executor layer of ForSt is 3,214 lines: `ForStStateExecutor` 262, `ForStStateRequestClassifier` 175, ten `ForStDB*Request` classes, the multi-get, iterate, and write-batch operations, five state classes, and two iterators. That is the true size of the piece that you must write.

Two more 1.20-era items get smaller.
- *Timers can start on the heap.* `HeapPriorityQueuesManager` lets you skip `ForStDBCachingPriorityQueueSet` (527 lines). ForSt itself defaults to `ForStDB`, so heap timers are a v1 shortcut that costs memory.
- *SlateDB already does the job of the ForSt `fs/` package.* That package is 4,241 lines of local-disk caching. SlateDB has a block cache and a disk cache built in. Another 2,832 lines of ForSt are metrics and options wiring, and `DefaultMetricsRecorder` covers that (§18).

The line count. Take the 23,934 lines of ForSt, and subtract `sync/` (4,925), `fs/` (4,241), and metrics and options (2,832). That leaves about 11,900 lines for the async core plus snapshot and restore. Snapshot and restore replace 4,020 lines of ForSt with `flushWithOptions(MEM_TABLE)`, `createDetachedCheckpoint`, and clone (verified in §16.6, §16.18, §16.19). So call it **6,000 to 9,000 lines**, against the 12,188 lines of cobble-flink.

**What 2.0 and later does NOT fix:**
1. Async state works only on the operators that somebody rewrote for it. On DataStream those are `AsyncKeyedProcessOperator`, `AsyncStreamFlatMap`, `AsyncWindowOperator`, `AsyncEvictingWindowOperator`, and the `co/` joins. On SQL, part of it works (group agg, streaming and window join, window agg) behind `table.exec.async-state.enabled`. Everything else falls back to `AsyncKeyedStateBackendAdaptor`, which is synchronous - for a backend that implements the sync `createKeyedStateBackend`. Point 2 is what this backend does instead.
2. `createKeyedStateBackend` is still abstract. Throw from yours in v1. Then async operators work, and everything else fails at startup. That is a reasonable line to draw.
3. You must handle 22 `StateRequestType` cases. The iterator cases need `DbIterator` bridged onto Flink's `StateIterator`, which loads asynchronously.
4. `executeRequestSync` must still work. Sync points route through it, so you need a blocking path.
5. Everything in §15.3 still holds: the JDK 22 floor, TTL that waits for compaction (§17.6), `await_durable` at about 1 ms per write until you batch, `NATIVE` savepoints only, and §17.1's open conditional-PUT question.

Point 5's NATIVE-only limit is about the savepoints this backend writes. Reading a RocksDB job's canonical savepoint into this backend already works: all five state kinds, TTL, and timers under both timer factories, at the same parallelism or double it (§15.7e).

**What is left for 2.0 and later:** a request and executor layer of a few thousand lines, plus the checkpoint and clone wiring that §16 already proved. It covers DataStream jobs on the async-capable operators.

#### 15.5a Where these claims come from (§15.5)
All of it comes from the `flink-runtime` 2.3.0 and ForSt 2.3.0 sources. The list: `AsyncKeyedStateBackend.java`, the `asyncprocessing/` package, `ExecutionOptions.java` for the buffer defaults, `javap -c` on `flink-runtime-2.3.0.jar` for the adaptor fallback and the `supportsAsyncKeyedStateBackend` default, and a directory listing for the async operator list. The scan-then-delete in the ForSt `MapState.clear()`: `ForStDBBunchPutRequest.process`. Its one `deleteRange`: `ForStIncrementalCheckpointUtils.deleteRangeData`. Line counts: `wc -l` over the ForSt sources. Cobble: `CobbleMapState.clearState`, 12,188 lines in total.

### 15.6 Disk layout across ForSt / Cobble / SlateDB, and what it does to recovery

Here are the three disaggregated-state engines side by side. The place where each one keeps its bytes sets the cost of restore, scale-down, scale-up, and checkpointing.

#### 15.6.1 Where the bytes live

| | **ForSt 2.3.0** | **Cobble** | **SlateDB 0.14.1** |
|---|---|---|---|
| Primary data location | `state.backend.forst.primary-dir`, default `"checkpoint-dir"` | volumes tagged `PRIMARY_DATA_PRIORITY_{HIGH,MEDIUM,LOW}` | object store, always |
| Can primary be local? | ✅ `"local-dir"`, and `sync.enforce-local` defaults to **true** for sync operators | ✅ `localdir.primary-high-priority` (default `false`) | ❌ **no local-primary mode exists** |
| Local cache default | Needs `cache.size-based-limit` (default 0) **or** `cache.reserve-size` (default **256 MB**), so it is **ON** in practice | A `CACHE`-kind volume. `block_cache_hybrid_enabled` is **false** | **OFF** (`object_store_cache_options.root_folder = None`) |
| What the cache holds | **whole SST files** (`FileBasedCache` calls itself "a file-granularity LRU cache") | foyer hybrid, one block at a time | 4 MiB SST parts |
| Cache cap when on | leave-N-free (`reserve-size`), or a hard byte cap, or both | `block_cache_hybrid_disk_size` (defaults to the in-memory cache size), plus an optional `volume.size_limit` | `max_cache_size_bytes` = **16 GiB per DB** |
| Compression default | **Snappy** at all levels (`compression.per.level`) | **None at L0 and L1, Lz4 at L2 and below** (`sst_compression_by_level`) | **None** (§16.22) |
| Other local files with a remote primary | RocksDB LOG, OPTIONS, CURRENT, plus `db_log_dir` | manifest and meta, unless you point them at the checkpoint volume | none (§9A) |

The two defaults are opposites. The ForSt cache is on when you install it, and it grows until only 256 MB of disk is free. SlateDB writes no local bytes until you set `root_folder`, and then it caps itself at 16 GiB per DB (§9A). ForSt skips its cache when the cache dir and the primary path sit on the same filesystem, and the 256 MB reserve applies only to the disaggregated setup.

#### 15.6.2 Restore cost is the number of bytes that must move first

**SlateDB:** one manifest write. A clone copies no data, so a restore takes about the same time at any state size (verified in §16.18, §16.19). The cost appears on the first reads.

**ForSt:** free, or a full download, and the path decides which. A failover inside the same job links the files and moves no bytes. A savepoint under a new job ID falls back to `CopyDataTransferStrategy` and downloads everything. Same bytes, same cluster, ten times the cost.

**Cobble:** the fast path needs an exact match (`keyGroupRange.equals(source.keyGroupRange)`), and then it takes over the old DB in place. Everything else goes through `restoreRescaledDb`.

#### 15.6.3 Scale-down: who rewrites the bytes

**ForSt:** every scale-in goes through the merge path. With the default `use-ingest-db-restore-mode = false`, it opens a temporary RocksDB per extra handle and rewrites the rows one at a time into the base DB. A move from P=8 to P=1 downloads all 8 shards and rewrites 7 of them, and it decompresses and recompresses each one (Snappy by default). In the disaggregated setup, those temporary DBs live in remote storage. Ingest mode (`setMoveFiles(true)`) helps, and it still downloads every byte to check the ranges.

**Cobble:** it defers the copy. Nothing on the critical path depends on the size. `addRestoreSourceVolumes` adds one `READONLY` volume per source directory, so a downscale from P=64 to P=1 registers up to 64 volumes. Promotion copies the bytes into the writable primary in the background, where it competes with live traffic.

**SlateDB:** it reshards in the manifest. A downscale is a union clone, and `external_dbs` removes duplicate `(path, source_checkpoint_id)` pairs. §16.18 verifies P=4 to P=1. No bytes move. This is where SlateDB looks best next to the row-by-row rewrite of ForSt.

A SlateDB downscale does have costs. The union runs synchronously in `initializeState`, and it takes longer with more sources. Reads on the smaller topology touch more files until compaction rewrites them. The object-store bill does not fall either, because `external_dbs` keeps the sources pinned, and nothing is truly deleted until the 900s compactor pin releases (§16.13).

#### 15.6.4 Scale-up: fan-out, and what clipping leaves behind

**ForSt:** a scale-out takes the single-handle branch only when a new range sits entirely inside one old range, which is often false. Otherwise the transfer fans out. From P=2 to P=16, each of 8 new subtasks fetches the whole old handle before it clips it. The total bytes are about state x (newP/oldP). Clipping does not return the space (`use-delete-files-in-range` defaults to false), so after P=2 to P=16 you carry about 8x the primary footprint until compaction. The way Flink rescales decides whether any of this is free. The adaptive scheduler keeps the job ID and links the files. A savepoint and resubmit gets a new job ID and downloads everything.

**Cobble:** it handles both directions the same way, through `restoreRescaledDb`. The fan-out returns during promotion, where several new subtasks each pull their own slice out of the shared `READONLY` source volumes, in the background.

**SlateDB:** projection was built for this case. §16.9 verified clone plus projection with no scan-copy at all. It also leaves no pile of tombstones, because the readable data is already limited to the range. The object-store footprint stays near 1x, because the SSTs are shared through `external_dbs`. It costs you the lineage: the parent stays pinned until compaction collapses the clone chain (§6.5, §8).

| P 2 to 16 | bytes on restore path | primary footprint after | deferred work |
|---|---|---|---|
| ForSt, cross-job | ~8x state (fan-out download) | ~8x until compaction | compaction, to drop the clipped ranges |
| ForSt, same-job adaptive | ~0 (file link) | ~8x until compaction | same |
| Cobble | ~0 | 1x, then it grows to ~8x as promotion runs | background promotion of 16 slices |
| SlateDB | ~0 | ~1x (shared SSTs through `external_dbs`) | compaction, to collapse the clone chain |

#### 15.6.5 Checkpointing: what each engine writes

**ForSt** with the default primary-dir copies nothing on a checkpoint. The sync phase flushes the memtable and holds a file-deletion lock until cleanup, so the primary storage grows for a time. The async phase uses `ReusableDataTransferStrategy` when the DB and the checkpoint share a filesystem, which is the default, and it calls `giveUpOwnership` instead of copying bytes. This is the best argument for the disaggregated mode of ForSt: the SSTs are already in the checkpoint filesystem.

Point the primary at local disk, and you get `CopyDataTransferStrategy` instead. It uploads every SST written since the last snapshot. Two cases become a full upload: a savepoint (`NO_SHARING`, §15.6.6), and the first checkpoint after a rescale, which has no upload history. So the reuse strategy makes it free, and a local primary makes it a full re-upload.

**Cobble** reports handles that carry metadata only. `startAsyncSnapshot()` returns at once, with no flush on the task thread. Cobble owns the file lifetime through retain and expire, so a missed abort or subsume notification leaves state behind that Flink cannot see.

**SlateDB** turns a checkpoint into a manifest pin. It costs `flushWithOptions(MemTable)` plus `createDetachedCheckpoint`, which are two S3 round trips in the synchronous barrier path (§17.5). The checkpoint that Flink sees is a few bytes. It uses no local disk and no deletion lock. It has no incremental mode and no full mode, so the first checkpoint after a rescale costs the same as every other one.

You are left with the lifetime (§17.2, rated High). The detached checkpoint must outlive the Flink checkpoint that points at it, either with `lifetime=None` or with `refreshCheckpoint`. Old ones need an explicit `deleteCheckpoint`. Nothing in the binding does any of this for you.

| | sync phase | bytes uploaded per checkpoint | file ownership | transient space |
|---|---|---|---|---|
| ForSt, primary = checkpoint-dir | memtable flush plus deletion lock | ~0 (link plus `giveUpOwnership`) | passed to the JM | the deletion lock blocks the cleanup of dead files |
| ForSt, primary = local-dir | same | the new SSTs since the last snapshot, and **all of them** on a savepoint or on the first checkpoint after a rescale | the JM, through the shared registry | same, plus the upload staging |
| Cobble | `startAsyncSnapshot`, and it does not block | a metadata blob only | **Cobble**, through retain and expire. The JM sees no files | kept snapshots pin volume files |
| SlateDB | `flushWithOptions(MemTable)` plus `createDetachedCheckpoint`, both S3 round trips | the L0 SSTs that the flush wrote. The handle is a cp id | SlateDB, through the detached-cp lifetime | none locally, and about 900s of GC lag remotely |

The three engines put the cost of a rescale and a checkpoint in three different places. ForSt puts it on the restore and checkpoint paths, where the metrics show it. Cobble pushes it into background promotion and into its own snapshot lifetime. SlateDB moves almost all of it into compaction and lineage, and nothing in the Java binding schedules either one for you.

#### 15.6.6 Savepoints: the one operation where ForSt is the expensive engine

**ForSt:** `NO_SHARING` turns off both cheap paths. The zero-copy disaggregated checkpoint becomes a full SST copy, streamed in 64 KB chunks, 4 files at a time. The scope drops to `EXCLUSIVE`, so the next incremental checkpoint starts with no history. It is also native only. Canonical throws.

**Cobble:** it copies nothing and reads everything. It supports both formats. Canonical means a full scan into uncompressed rows. Native gives the same metadata-only handle as a checkpoint, and it points into Cobble's volumes. Do not treat native as portable (`supportsNoClaimRestoreMode() = false`).

**SlateDB:** it cannot tell a savepoint from a checkpoint. Both are a flush plus `createDetachedCheckpoint`. It is cheap to take and expensive to keep, because a retained savepoint pins every SST that it points at (§17.2, rated High). ForSt is the opposite: expensive to make, and self-contained once made.

| | disk during savepoint | bytes written | portable artifact? |
|---|---|---|---|
| ForSt | none locally with a remote primary. The whole state is read and rewritten through the TM | every live SST, `EXCLUSIVE` scope, and no reuse history kept | native only. Canonical throws |
| Cobble, canonical | the kept snapshot pins volume files. No copy, and no second DB | the whole state as canonical rows, uncompressed | yes, in Flink's own format |
| Cobble, native | the same pin | a metadata blob only | no. It points into Cobble's volumes, and Cobble owns the lifetime |
| SlateDB | none | the flushed L0 SSTs plus a manifest entry | no. It is a checkpoint id whose pin must outlive the savepoint |

#### 15.6.7 After a failover, ForSt starts with an empty file cache

The ForSt cache dir has `attempt_<N>` in the path, so a restarted attempt gets a new directory and an empty cache. ForSt writes the cache only on the way out ("only newly generated SSTs are written to the cache"), so reads after a failover go to remote storage. A hard TM crash leaves the old attempt directories behind.

The SlateDB `root_folder` can be a fixed path that survives a restart, and `scan_interval` rebuilds the evictor map from what it finds on disk. **Not verified:** whether a cloned DB can still use the cached parts. Test that before you depend on a warm cache after a restore.

#### 15.6.8 Compression decides how many bytes a cold restore fetches

SlateDB ships with `compression_codec = null` (§16.22), so cold reads fetch uncompressed blocks. That is 10.24x the bytes that Zstd needs. ForSt defaults to Snappy, and Cobble to Lz4 from L2 down. One line fixes it: `settings.set("compression_codec", "\"Zstd\"")`. It is the cheapest recovery-latency win available.

Nothing warms the caches after a clone. The clone inherits SSTs that this handle never wrote, and its cache starts empty (§9.1c). So except through `Db.warmSst`, every first block read after a restore pays for an S3 round trip.

#### 15.6.9 Keeping a stale writer out during recovery

**SlateDB** fences. A fenced subtask gets `Error.Closed{reason=Fenced}` on its next call (§17.9). It is safe by default against a TaskManager that will not die.

**Cobble** turns fencing off (`governanceMode = NOOP`), and it trusts Flink to never give the same key-group range to two subtasks. When a recovery races a zombie TM, SlateDB notices it and Cobble does not.

#### 15.6.10 Where these claims come from (§15.6)
Every claim about ForSt comes from the ForSt 2.3.0 sources: `ForStStateBackend`, `ForStOptions`, `ForStFlinkFileSystem`, `DataTransferStrategyBuilder`, `ForStIncrementalRestoreOperation`, `ForStIncrementalCheckpointUtils`, `ForStNativeFullSnapshotStrategy`, `ForStIncrementalSnapshotStrategy`, and `ForStConfigurableOptions`. Cobble comes from the `cobble-state` module: `CobbleKeyedStateBackendBuilder`, `CobbleSnapshotStrategy`, `CobbleStateBackend`, `CobbleFlinkConfigMapper`, and `CobblePathUtils`. The SlateDB side: §5.3, §6.3, §16.6, §16.7, §6.5, §8, §9.1c, §9A, §16.9, §16.13, §16.17 to §16.22, §17.2, §17.5, and §17.9.

### 15.7 Implementation plan: a SlateDB `AsyncKeyedStateBackend`

§15.5 sized the work. This is the build order, for the Flink 2.0-and-later async SPI only. The phase numbers follow the dependencies.

**Scope:** DataStream jobs on async-capable operators, plus part of SQL (group agg, streaming and window join, behind `table.exec.async-state.enabled`) - window agg reaches its async operator too, but not correctly: row 15 is a real Flink bug, upstream and still unfiled; row 17 is Flink's own documented processing-time behavior, amplified by this backend's latency, not a defect. See `flink-slatedb-backend/SQL-SUPPORT-MATRIX.md`'s notes on `win_tumble_onephase_diag`/`win_tumble_proctime` for both. Everything else does not run, synchronously or otherwise: `createKeyedStateBackend` throws, so an operator with no async implementation fails the job at deployment. `NATIVE` savepoints only.

**Phase 0, module.** A new Maven module, on JDK 22 or later, because that is the FFM floor of SlateDB (§16.3, §17). Flink 2.3.0 compiles to class version 55, so a JDK 22 `--release 22` build reads it. The constraint runs one way only.

**Phase 1, backend and registration.** `SlateDbStateBackend implements ConfigurableStateBackend`. `supportsAsyncKeyedStateBackend() = true`. `createKeyedStateBackend` throws in v1. Register through `StateBackendFactory` plus reflection on `state.backend.type`. About 600 lines. ForSt spends 996, and most of them are RocksDB options.

**Phase 2, key encoding and the state registry.** One SlateDB per subtask. The key prefix is the big-endian key group, then the state id, then the serialized key, then the namespace (§6.1). Use `CompositeKeySerializationUtils`. Big-endian is the important part. It makes each key-group range one unbroken byte range, which is what `withProjectionRange` needs (§17.3). About 500 lines.

**Phase 3, state classes.** Subclass the Flink `Abstract{Value,List,Map,Reducing,Aggregating}State` with something like the `InnerTable` of ForSt, which is 1,082 lines there. TTL needs no work here, which §15.7c found by building it: in state v2 `TtlStateFactory` wraps the state and drops expired values on read, so the state classes never see a timestamp. What §17.6 predicted still holds, but it is about disk rather than correctness: with no compaction filter registered, an expired value keeps its bytes.

**Phase 4, the `StateExecutor`.** Everything rests on this piece. A classifier sorts 22 `StateRequestType` cases into get, put, and iterate groups. There is no `multiGet`, so start N `CompletableFuture` gets and `allOf` them (§16.14: 10.3 us/op at 256 in flight). Writes go into one `WriteBatch` with `await_durable = false`. `executeRequestSync` blocks on the future, and it will be slow. ForSt spends 3,214 lines. Expect 1,200 to 1,500 without multi-get and without RocksDB options.

**Phase 5, iterators.** Bridge `DbIterator` onto Flink's `StateIterator`, which loads asynchronously. `MapState.clear()` becomes `scanPrefix` plus one `WriteBatch.delete` per key, as in ForSt. About 600 lines, and it is the most detailed part.

**Phase 6, timers on the heap.** Use `HeapPriorityQueueSetFactory`, which the javadoc allows. It skips the 527 lines of `ForStDBCachingPriorityQueueSet`. It is a v1 shortcut that costs memory.

**Phase 7, snapshot and restore.** Already proven end to end (§16.6, §16.18, §16.19). Use `flushWithOptions(MemTable)` plus `createDetachedCheckpoint`, and restore through `CloneBuilder.withSource` plus `withProjectionRange`. `NATIVE` savepoints only. Two things need a fix: the synchronous union in `initializeState`, and §17.5's checkpoint-timeout risk.

**Phase 8, the checkpoint lifecycle.** You cannot skip this phase. It manages the detached-checkpoint lifetime (§17.2): `refreshCheckpoint` on the pins a long-running job still needs, `deleteCheckpoint` on the ones nobody does. Deleting on `notifyCheckpointComplete`, `Aborted` and `Subsumed` is the easy half. The other half is the refresh, which matters as soon as a lifetime is set, and a sweep for pins orphaned by a crash between pinning a checkpoint and Flink confirming it. §15.7d has both built, along with the failover bug they turned up. Collapsing the clone chains (§6.5, §8) is not something this phase can do from Java: the uniffi surface reads compaction state (`listCompactions`, `readCompaction`, `readCompactorStateView`) and has no method to submit one. That leaves SlateDB's own background compactor. Fencing (§17.9) is the one thing in your favor: a fenced subtask fails the task, and Flink clone-restores.

**Phase 9, metrics, config, tests.** Use `DefaultMetricsRecorder` (§18), which SlateDB only installs if you ask for it. Ship `compression_codec = "Zstd"` as the default (§16.22), and let the other forty-odd settings through by prefix rather than mirroring each one. The 23 e2e mains become the regression suite. §15.7d has this built too: 23 gauges, a `settings.<key>` prefix validated on the JobManager, and 68 checks across five test classes. What it leaves for later is deleting the generation directories a restarted job leaves behind, which needs a store listing the uniffi binding does not expose. `flink-slatedb-backend/COVERAGE-GAP-PLAN.md` grew that suite well past this count, porting primitive-semantics, executor, checkpoint-lifecycle, TTL, timer-rescale, and config/encoder cases against Cobble's and ForSt's own test suites rather than reinventing coverage from scratch.

| phase | ForSt's equivalent | estimate |
|---|---|---|
| 1 backend + factory | 996 + 34 | 600 |
| 2 key encoding + registry | 479 + 125 | 500 |
| 3 five state classes | 1,082 | 1,000 |
| 4 StateExecutor + classifier + requests | 3,214 | 1,200-1,500 |
| 5 iterators | 305 + iterator classes | 600 |
| 6 heap timers | 527, skipped | 150 |
| 7 snapshot / restore / clone | 4,020 | 800 |
| 8 checkpoint lifecycle | none | 400 |
| 9 metrics + config | 2,832 | 300 |

The total is 5,550 to 5,850 lines. That is inside §15.5's 6,000-to-9,000 range, and below the 12,188 lines of cobble-flink for the 1.20 synchronous route. Phases 1 to 4 give you a walking skeleton: a `ValueState`-only backend that checkpoints and restores. Build that first. It either reaches the throughput that §16.14 predicts, or it does not, and everything after phase 4 is bulk work with little left to learn.

All nine phases are now written, minus SlateDB-backed timers. The whole backend is 4,257 lines across nineteen files against an estimate of 5,550 to 5,850, plus 2,275 test lines. The estimate was high because it was anchored on ForSt, and most of what ForSt spends those lines on is RocksDB: options classes, a caching priority queue, and a file system. Phases 4 and 5 landed closest to their estimate. They also merged: the executor holds the paging logic rather than handing it to iterator classes of its own, so the 1,800-to-2,100 estimated for the two of them came to 1,027 with the request container and the map iterator counted in. Phases 8 and 9 came to roughly 700 lines against 700: 200 for the lifecycle methods in `SlateDbResource`, 303 for `SlateDbMetrics`, 181 for `SlateDbSettingsBuilder`, and the config and wiring on top. That the estimate matched is luck. ForSt has no equivalent of phase 8, so 400 was a guess rather than a ratio.

Four things are still unsettled. §17.1's conditional-PUT question is open, and it matters for compare-and-set state. Your own compaction filters (RFC 0017) are unbound and compiled off in the shipped JAR, so background TTL cleanup stays lazy whatever phase 3 does. Nothing makes `executeRequestSync` good on top of millisecond remote reads, but an operator with no async implementation never reaches it on this backend: `createKeyedStateBackend` throws first, and the job fails at deployment instead of running slowly. And the generation directories a restarted job leaves behind stay on the store, because deleting one needs a recursive listing the uniffi binding does not expose (§15.7d).

#### 15.7a Phase 1, done and measured

Phase 1 is written and it runs. The module is `flink-slatedb-backend/`; phase 1 was 360 lines plus 167 test lines, and §15.7c reports what it grew into. It runs on JDK 25 against Flink 2.3.0, at class-file version 67. `SlateDbStateBackendLoadTest` runs `StateBackendLoader.loadStateBackendFromConfig` and passes 23 checks:

| check | result |
|---|---|
| `state.backend.type` = FQCN resolves to `SlateDbStateBackend` | pass |
| `supportsAsyncKeyedStateBackend()` | true |
| `supportsSavepointFormat` | `NATIVE` yes, `CANONICAL` no |
| `supportsNoClaimRestoreMode()` | false |
| `useManagedMemory()` | false |
| compression default | `Zstd`, not SlateDB's `None` |
| in-flight reads default | 256, the §16.14 measured point |
| checkpoint lifetime default | 0 ms, meaning unbounded |
| orphan sweep default | on |
| `configure()` does not mutate the original | pass |
| `createKeyedStateBackend` | throws `UnsupportedOperationException` |
| operator state | Flink's `DefaultOperatorStateBackend` |
| `settings.*` keys collected, prefix off, dotted paths kept | `l0_sst_size_bytes`, `flush_interval`, `compactor_options.poll_interval` |
| a settings key SlateDB does not have | rejected |
| `flush_interval: 250ms` without quotes | rejected |
| `l0_sst_size_bytes: "16777216"` with them | rejected |
| `compression-codec: zstd` in lower case | rejected |
| a refresh fraction of 1 | rejected |

Three defaults differ from SlateDB's own: compression is on (§16.22), the checkpoint lifetime is unbounded (§17.2), and 256 reads run in flight (§16.14). `configure()` copies instead of mutating, because the backend is `Serializable` and goes to every TM. It also does the config rejecting, which is why seven of those checks are refusals: a `max-in-flight-reads` below 1, `timers.heap = false`, a refresh fraction outside 0 to 1, and anything SlateDB's own settings parser will not take. §15.7d says why the settings ones have to fail here.

#### 15.7c Phases 2-7, done and running: all five state types, TTL, iteration, rescale

At this point the backend was 3,328 lines across seventeen files, plus 1,599 test lines; §15.7d reports what phases 8 and 9 added. A Flink job on MiniCluster keeps keyed state in SlateDB across all five state types, checkpoints, gets cancelled, and restores with everything intact.

The five types are tied together by arithmetic, which is what makes the checks sharp. One counter drives all of them, so after the n-th record for a key the value state holds n, the map's values sum to n, the reducing state holds n, the aggregating state holds the mean of 1 to n, and the list ends at n. A write filed under the wrong state id, a double-applied reduce, or a scan that stopped a page early shows up as a number that disagrees with n. A check on "did it come back non-empty" would pass in every one of those cases.

`SlateDbBackendJobTest`, 12 checks:

| check | result |
|---|---|
| every key counted from 1 with no gaps | `[1..1157, 1..1157, 1..1156]` |
| one SlateDB database per subtask | 2 manifest directories, key groups 0-63 and 64-127 |
| map, reducing, aggregating and list agree with the record count | 138 rounds of reads |
| a map scan crossed the 128-entry page limit | widest scan returned 150 entries |
| TTL dropped the short-lived value and kept the long-lived one | 57 of 138 rounds read the expired value back as empty |
| checkpoint metadata written, JobManager accepted the handle | `chk-8` |
| every keyed handle reads back as a SlateDB pointer | 2 of 2 |
| each pointer carries every state's id | 2 of 2 handles name 7 states |
| handles are pointers, not copies | largest 307 bytes |
| restored job continued the counters | `[1132..2475, 1133..2475, 1132..2834]` |
| map, reducing, aggregating, list and TTL came back | `n=1150 entries=150 list=1050..1150 ttlAge=4424` |
| the restored job's own reads stayed consistent | pass |

The counters that continue at 1,132 are the point. A restore that lost state would start again at 1.

Two value states carry a TTL, one with a 60 ms lifetime and one with an hour, so both sides of expiry get exercised. The short one has to come back empty and must never come back from many rounds ago. The long one has to survive the run and the restore, and the age it reports (4,424 ms, across a restore) is what proves its write timestamp crossed the checkpoint instead of being reset.

Each subtask registers its seven states in a rotated order, so their name-to-id maps differ: one database has `count=1, buckets=2`, the other `count=7, buckets=1`. The restored job rotates once more, so the ids it would assign on its own are wrong for every key already on disk. Only the checkpointed map keeps them pointing at the right bytes. Registering in the same order everywhere would hide a broken map.

`SlateDbRescaleJobTest` runs 2 to 4 to 2 to 1 over six keys, each leg restoring from the last, 14 checks:

| check | result |
|---|---|
| the subtasks disagree about which id belongs to which state | 2 handles, 2 distinct maps |
| scale-up 2 to 4 kept every key's state | `[1..493 x6]` then `[488..1040 ...]` |
| after the split every state still agrees with the record count | 132 rounds |
| scale-down 4 to 2 kept every key's state | `[1035..2284 ...]` |
| after the merge every state still agrees | 300 rounds, 312 and 156 entries copied |
| the two handles about to be merged still disagree about the ids | 2 distinct maps |
| scale-down 2 to 1 kept every key's state | `[2276..3512 ...]` |
| the twice-merged state ids still point at the right states | `n=2300 sum=2300 total=2300` for all six keys |

Scaling up costs nothing: each subtask gets one handle, clones it, and the projection range clips it to the key groups it now owns. Nothing is read.

Scaling down is where bytes move. One subtask inherits several handles and a clone takes one source, so the handle with the largest overlap is adopted and the rest are read at their checkpoints and copied key by key. That copy rewrites the two-byte state id in every key it moves, because the same number means different states in the two databases. Getting it wrong does not throw. One state reads another's bytes, and if the deserializer accepts them the job carries on with garbage, which is why these checks are arithmetic.

A restored subtask inherits its base handle's map, so after the 4 to 2 merge both subtasks carry ids descended from the same p2 handle and their maps match. The 2 to 1 merge is where two lineages that still disagree meet, and it is the one that translates `buckets=1` to `buckets=2` and `count=7` to `count=1` on 312 copied entries. The test asserts the disagreement survived to that point rather than trusting the logs.

A closed list of types forced the handle design. `MetadataV2V3SerializerBase` gives byte tags to a fixed set of handle classes, so a `KeyedStateHandle` of your own dies on the JobManager. This works instead: write the pointer into a `ByteStreamStateHandle`, and wrap that in a `KeyGroupsStateHandle`. It is around 300 bytes on disk, most of which is the seven-entry state id map.

A restore is a clone. `SlateDbResource.open` reads the pointer, opens a short-lived `Admin` against the source path, and clones with a `KeyRange` projection. Both subtasks got their halves back, and the counts continued.

Flush first, then pin. In the other order, the checkpoint misses the newest writes, which is §16.2's bug through a different door.

`RecoveryClaimMode.CLAIM` is necessary. In `NO_CLAIM` mode, every checkpoint after a restore fails with `IllegalStateException`, because the backend refuses a forced full snapshot. The job runs and never checkpoints. Set `execution.state-recovery.claim-mode: CLAIM`. The reason is real: the restore depends on a checkpoint that the previous job pinned.

Two shutdown races appeared. `StateExecutor.shutdown()` returned without a wait for the active batches, and it now drains with a 10s ceiling. `snapshot()` on the task thread raced the Canceler that closes the resource, and that path is now synchronized. On a cancelled job, neither race mattered. On a graceful stop, the first one dropped writes.

Two things from the earlier run are still worth recording. `MapState` iteration pages at 128 entries, so the 150-bucket map forces the `ITERATOR_LOADING` continuation, and the test asserts a scan returned more than 128 entries so that path cannot silently stop being exercised. And the map's `putAll`, `contains`, `remove`, and `isEmpty` are driven by a probe pair that goes in and comes out again before the scans run, so a `remove` that only hid a value would show up in the scan counts.

Two things were still missing at this point. Timers on the heap stay a shortcut. The checkpoint lifecycle came next, in §15.7d, and building it turned up a bug that made every job in this section unrecoverable from a task failure.

TTL works, with a caveat. In state v2 Flink handles expiry itself. `TtlStateFactory` wraps the value in a `TtlValue` with a timestamp and drops it on read once it is too old, so the backend never sees a lifetime. The factory accepts one cleanup strategy, `cleanupInRocksdbCompactFilter`, and rejects the rest. This backend registers no such filter, so nothing sweeps expired values in the background and their bytes sit there until compaction happens to drop them. Reads are correct. Disk use is wasteful.

These tests show that the backend is correct. They do not show that it is fast. Six keys at 900 records/s tells you nothing about §16.14's numbers at real batch sizes.

#### 15.7d Phases 8 and 9, done and running: metrics, settings, and the checkpoint lifecycle

Phases 8 and 9 took the backend to 4,257 lines across nineteen files, plus 2,275 test lines. Two new test classes came with them: `SlateDbCheckpointLifecycleTest`, 16 checks, and `SlateDbFailoverJobTest`, 3 checks. All 68 checks across the five classes pass.

**Metrics.** SlateDB installs a no-op recorder unless you call `DbBuilder.withMetricsRecorder`, so a database built without it reports nothing at all. `SlateDbResource` builds one `DefaultMetricsRecorder` per database and `SlateDbMetrics` publishes 23 gauges from it into the group under `parameters.getMetricGroup()`. Each subtask registers its own, which the job tests print:

```
Registered SlateDB metrics under .taskmanager.<tm>.slatedb-count.track-per-key.0.slatedb.slatedb
Registered SlateDB metrics under .taskmanager.<tm>.slatedb-count.track-per-key.1.slatedb.slatedb
```

The group is one `slatedb`; the doubling in that line is `getMetricIdentifier("slatedb")` appending a name to the group it was asked about.

The recorder is a pull API. `metricByNameAndLabels` reads one series on demand, which is what a Flink `Gauge` wants, so nothing runs on a timer and the cost is one UniFFI call per gauge per scrape.

The recorder holds 125 series (§18) and 23 of them are published. Most of the 125 is `object_store.request_count` and `request_duration_seconds` crossed over 12 API names and 2 components, and all of it per subtask would be 125 times the parallelism for a reporter to carry. The 23 answer operational questions: is a write stall coming (`l0SstCount` against `l0_max_ssts`, plus `backpressureCount` and the two `l0StallCount` variants), is native memory growing (`memSizeBytes`, `walBufferBytes`, neither visible to the JVM), how much is being written (`writeOps`, `memtableFlushes`), is compaction keeping up (`compactionAgeSecs`), is the cache working (hit and miss split by data block, index and filter), and how many object-store requests this is costing (gets, puts, deletes, errors, and two mean latencies). Read permits in use and batches in flight come from the executor, because no SlateDB metric knows what a state request batch is.

Four things the recorder's shape forced. Counters are published as gauges holding the running total, since a Flink `Counter` owns its own value and only takes `inc()`. The `db_cache.access_count` labels are matched by a scan over `metricsByName` rather than by passing an ordered pair, because `metricByNameAndLabels` matches the list as given and a label order that changed would return zero without saying so. Object-store requests are summed over the API names inside one op: a data read is `get_range` and a manifest read is `get`, and S3 bills both as a GET. Latency is the histogram's own sum over its own count, because a gauge holds one number and the buckets would be 20 series per subtask.

The two-method split in `SlateDbMetrics` works around Java overload resolution. `MetricGroup.gauge` takes a `Gauge<T>`, and a lambda returning a primitive fits both `Supplier<Long>` and a double-returning interface through boxing and widening, so one overloaded name would be ambiguous at every call site. Hence `gauge` and `doubleGauge`. Doubles exist because a mean latency in milliseconds rounded to a long reads as 0 for most local-store reads.

**Settings passthrough.** SlateDB has around forty settings and this backend names one of them. The rest go through `state.backend.slatedb.settings.<key>`, with the key and the value handed to `Settings.set` as they arrive:

```yaml
state.backend.slatedb.settings.l0_sst_size_bytes: 16777216
state.backend.slatedb.settings.flush_interval: "250ms"
state.backend.slatedb.settings.compactor_options.poll_interval: "10s"
```

The value is JSON, which is the part that catches people. `flush_interval` needs its quotes, and without them serde fails on "expected value at line 1 column 1" because a bare `250ms` is not JSON. A number-typed setting is the opposite: `l0_sst_size_bytes` takes `16777216` and rejects `"16777216"` with "invalid type: string, expected usize". §16.22 found the same thing on the codec, where `"Zstd"` works and `zstd` does not. Dotted paths reach nested fields. Setting a whole nested object needs every field of it, since serde rejects a partial one.

A key SlateDB does not have is accepted and ignored. `set("not_a_real_key", "1")` returns normally and leaves the settings byte-identical, so a misspelled key is a tuning change that silently never happened. `SlateDbSettingsBuilder` compares the JSON before and after each key and rejects one that changed nothing. A key set to the value it already holds fails the same check, which is the trade: telling those two cases apart needs the full list of settings names, and avoiding that list is why the prefix exists.

All of it is validated in `configure()`, on the JobManager, by building a `Settings` and throwing it away. Otherwise the first bad key surfaces when a TaskManager opens its database, which is after scheduling, and arrives as a task failure rather than a config error. `configure()` runs where the native library may not be loaded, so an `UnsatisfiedLinkError` there is logged and skipped; the TaskManager checks the same keys when it opens for real.

**The checkpoint lifetime.** A retained Flink checkpoint has no expiry. A SlateDB detached checkpoint with a finite lifetime does. Let the second go and the first points at nothing, which shows up as a failed restore weeks later. `refreshCheckpoints` pushes every `flink-cp-*` pin's expiry forward by a full lifetime, and `Admin.refreshCheckpoint(id, null)` makes one unbounded.

⚠️ **Keep a finite lifetime at 1 hour or more.** The module started with shorter lifetimes, and they raced the Flink checkpoint interval: SlateDB GC deleted a checkpoint that Flink still considered restorable. The module now enforces a 1-hour floor and defaults to 7 days. This backend rejects a finite `checkpoint.lifetime` below 1 hour in `configure()`. An expired pin does not break a restore by itself, because GC deletes files only when it runs, but nothing protects the files after that.

It runs from `notifyCheckpointComplete` rather than from a timer. That callback is the one that says a checkpoint is retained, which is what makes its lifetime matter, and a daemon thread per subtask would need a shutdown handshake against `close()`. A rate limit keeps it from being a manifest write per barrier: `checkpoint.refresh-fraction` of the lifetime has to pass first, a third by default, so two refreshes can be missed before anything expires. The case a timer would cover and this does not is a job that stops checkpointing for longer than its lifetime. That includes a job that is simply stopped. Its restore still works until GC or a generation sweep deletes the files, which is what went wrong in §16.26.

Every named pin gets refreshed, including the older ones. Between a pin and its confirmation there are two, and the older one is what a restore uses if the newer checkpoint never completes. The unbounded default skips the whole thing. A savepoint pins under a different name, `flink-sp-*`, always unbounded, and the refresh walk never touches it because it only looks at `flink-cp-*`.

**Orphaned pins.** A subtask unpins its old checkpoints when Flink confirms a newer one. A kill between the pin and the confirmation leaves one pinned with nothing pointing at it, and a pinned checkpoint holds every SST its manifest names against compaction. On open, the backend lists the checkpoints at each restore source and deletes the `flink-cp-*` ones below the one it is restoring from, except the newest `state.checkpoints.num-retained` pins overall (the restore point plus however many more that option asks for).

Two details make that safe. The pins live at the *source* path, so the sweep opens an `Admin` per source rather than looking at its own; the first version of this looked in the wrong place and deleted nothing. The name prefix is the guard: `listCheckpoints` returns the unnamed pin a clone leaves at its parent to hold the SSTs it reads, and deleting that one would strip a live clone of its data. The test asserts the unnamed pin survives and that the restored database still reads what the source wrote.

**Savepoints and num-retained, and the bug they shared.** Both were broken before DESIGN-GAP-PLAN.md phase 2, and for the same reason: `snapshot()` ignored `CheckpointOptions` entirely, so a savepoint pinned exactly like a checkpoint and went into the same `pendingCheckpoints` map. Flink draws a savepoint's id from the same counter a checkpoint uses, and `notifyCheckpointComplete(N)` unpinned every pending id below `N`. Take a savepoint at id 15, let checkpoint 16 complete on the same job, and the savepoint's pin was gone - the directory still existed, and restoring from it failed. `state.checkpoints.num-retained` above 1 failed the same way and for the same reason: the eviction kept only the single newest id no matter what the option said, so chk-(N-1) was unpinned the moment chk-N completed. Now `snapshot()` reads the checkpoint type: a savepoint pins under `flink-sp-*` with an unbounded lifetime and never enters `pendingCheckpoints`, so no later checkpoint's completion can touch it, and `notifyCheckpointComplete` keeps the newest `num-retained` completed pins rather than only one. `SlateDbSavepointJobTest` pins all three cases: a savepoint survives two checkpoint completions after it, `num-retained: 2` restores from chk-(N-1) as well as chk-N, and restoring from chk-N (which runs the sweep above) deletes neither its own pin nor the savepoint's.

**Generations, and the bug they fix.** A restore is a clone, and SlateDB refuses to clone a database onto itself: "parent path must be different from the clone's path". A subtask that fails and restarts inside the same job comes back with the same `JobID`, so the same path, holding the database it just died on, and Flink hands it a checkpoint pointing there. Every such restart failed to open.

Flink's region failover made that fatal. One task failure restarts the whole pipelined region, so every subtask in it re-opens its state backend, including the ones that never failed. All of them tried to clone onto themselves, the job burned its restart attempts, and it died with `Recovery is suppressed by FixedDelayRestartBackoffTimeStrategy`. No test before `SlateDbFailoverJobTest` covered this, because a restore from a retained checkpoint runs as a new job with a new `JobID` and therefore a path nothing has ever written to.

So the database now lives one level lower, in `<root>/<job>/<operator>/<subtask>/g<n>`, and each attempt clones into the next free generation. `open` walks upward from `g0` and takes the first path with no database in it. Attempt number stays out of the path on purpose: a restarted attempt has to find what its predecessors left, and Flink's attempt numbers restart from zero on a full job restart, so they do not identify a generation anyway.

Generations would be needed even if SlateDB allowed the self-clone. A clone into a path that already holds a database succeeds and keeps what it finds there, so reopening in place would resurrect the writes the dead attempt made after its last checkpoint. Flink replays the records that produced them. `SlateDbCheckpointLifecycleTest` writes one such key, kills the attempt, restores, and asserts the key is gone.

`readManifest(null)` is the existence check, on measured grounds: it returns null on a path with no database in about 1 ms, where `listCheckpoints` throws and took 303 ms doing it. A store that will not answer at all is treated as a failed restore rather than as an empty path, because guessing "empty" would put a fresh database where an old one lives.

**What is left.** The generation directories accumulate, one per restart. Their pins get swept, so compaction can drop the SSTs, but the directories themselves stay. Deleting one needs a recursive listing of the store, and the uniffi binding does not expose one. A store lifecycle rule on the state prefix does the same job today.

The module in §16.26 (0.17.0) added an opt-in stale-generation sweep, and its first version had a bug worth knowing before you write one. It protected only the shard's own clone sources. After a scale-up whose pins had expired, one subtask deleted a generation in its shard folder that another subtask still had to clone from, and that subtask failed to restore. A sweep must skip every generation referenced by any handle in the restored checkpoint, not only its own.

The test classes are plain mains, same as the rest of this repo:

```bash
cd flink-slatedb-backend
export JAVA_HOME=~/.sdkman/candidates/java/25.0.3-tem
mvn -q test-compile
mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt
mkdir -p native && (cd native && unzip -oj \
  ~/.m2/repository/io/slatedb/slatedb-uniffi/0.18.1/slatedb-uniffi-0.18.1.jar \
  'darwin-aarch64/libslatedb_uniffi.dylib')
"$JAVA_HOME/bin/java" --enable-native-access=ALL-UNNAMED \
  -Djava.library.path=native \
  -cp "target/classes:target/test-classes:$(cat cp.txt)" \
  io.slatedb.flink.state.SlateDbCheckpointLifecycleTest
# also: SlateDbStateBackendLoadTest, SlateDbBackendJobTest,
#       SlateDbRescaleJobTest, SlateDbFailoverJobTest, SlateDbSavepointJobTest
```

`SlateDbFailoverJobTest` logs `Could not perform checkpoint 10 for operator count-and-fail` on its way through, which is the induced failure firing from inside `processElement` while a barrier is in flight. The stack names the test's own throw. It is not a backend failure, and the job recovers from it, which is the point of the test.

#### 15.7e List state's on-disk format, and what it costs

`flink-slatedb-backend/MIGRATION-PLAN.md` investigates moving a job between this backend and RocksDB/ForSt with its state intact. Its first phase changed how list state is stored: from a count-prefixed blob (`[count:int][len:int][bytes]...`) to Flink's own canonical format (`ListDelimitedSerializer`, elements joined by a delimiter byte, no length prefixes). A SlateDB checkpoint or savepoint written before this change, and containing list state, does not read back after it. Map, value, reducing, and aggregating state are unaffected.

The format switch was a prerequisite for the import direction, and landed first for that reason. Import itself has since landed too (Phase 2, `SlateDbCanonicalImporter`): a RocksDB job's canonical savepoint restores into this backend, all five state kinds, TTL, and timers under both timer factories, at the same parallelism or double it (`SlateDbCanonicalCrossBackendTest`, `SlateDbRocksToSlateMigrationTest`, and the SQL leg in `SlateDbSqlMigrationTest`). `SlateDbResource.open` still refuses any handle that is neither its own pointer nor a canonical savepoint, and a mix of the two is refused the same way. Export is still unbuilt: Flink refuses canonical export on any async backend (`UnsupportedOperationException("Not supported yet.")`), and the offline exporter that would work around it (Phase 3) waits on a serializer-snapshot prerequisite that has not landed.

#### 15.7b Where these claims come from (§15.7)
The SPI shapes: `javap` on `flink-runtime-2.3.0.jar` (`StateBackend`, `AsyncKeyedStateBackend`, `AsyncExecutor`, the 23 constants of `StateRequestType`, and the rest). The ForSt shape: `ForStStateBackend`, `ForStKeyedStateBackend`, `ForStInnerTable`, `ForStStateRequestClassifier`, `ForStStateExecutor`. The SlateDB binding: `javap` on `slatedb-uniffi-0.14.1.jar` (the 25 methods of `DbInterface`, `AdminInterface`, `CloneBuilder`, `CheckpointOptions`, `CloneSourceSpec`, `KeyRange`). The phase 1 code: `flink-slatedb-backend/` in this repo. The phase 2 to 7 code: `SlateDbKeyedStateBackend`, `SlateDbStateExecutor`, `SlateDbResource` and the classes around them, plus `SlateDbBackendJobTest` and `SlateDbRescaleJobTest`. The phase 8 and 9 code: `SlateDbMetrics`, `SlateDbSettingsBuilder`, the lifecycle and generation methods of `SlateDbResource`, plus `SlateDbCheckpointLifecycleTest` and `SlateDbFailoverJobTest`. The closed handle type list: `MetadataV2V3SerializerBase`. The TTL behaviour: `org.apache.flink.runtime.state.v2.ttl.TtlStateFactory`, which rejects every cleanup strategy but the compaction filter. The missing compaction trigger: `javap` over all 285 classes of `slatedb-uniffi-0.14.1.jar`, where `SUBMITTED` appears as a `CompactionStatus` value and no method submits one. The `NO_CLAIM` failure, the two shutdown races, and the id-map divergence across a rescale came from running the code, and not from reading it.

The pin and clone behaviour in §15.7d came from four probe programs against 0.14.1, each of which changed the code that followed it. `listCheckpoints(String)` takes a name filter and not a path: passing the database path returns nothing, and `null` returns everything. Pins live at the parent's path, never at the clone's: a clone of `/src` into `/tgt` leaves 4 pins at `/src` and 0 at `/tgt`, one of them the named `flink-cp-5` and three unnamed. A clone leaves an unnamed pin at its parent, which is what holds the SSTs it reads, and deleting the parent's *named* pin does not break it. A clone cannot target its own parent path. A clone into an occupied path succeeds and keeps what it finds there, which is how the post-checkpoint write was still readable before generations existed. `Settings.set` accepts an unknown key and leaves the JSON byte-identical. `deleteCheckpoint` is idempotent. `readManifest(null)` returns null on a path with no database in about 1 ms; `listCheckpoints` on the same path throws, and took 303 ms. The valid codecs come from SlateDB's own error text, which lists `'Snappy', 'Zlib', 'Lz4', 'Zstd'`.

---

## 16. Empirical Verification (runnable PoC)

Everything above §16 came from reading source. This section came from running code against `io.slatedb:slatedb-uniffi:0.14.1` and real Flink (1.20.1, 2.3.0) on MiniClusters. Three things appeared only when the code ran: §16.2 (silent data loss), §16.3 (JDK 25 works), and §16.13 (a 15-minute GC lag).

### 16.1 Results
| Module | What ran | Result |
|---|---|---|
| `flink-1.20-poc` | Flink 1.20.1 MiniCluster: §3 KeyGroupRange reconstruction, §0 `open(Configuration)` + deprecated getters, §13.5 ownership partition | ✅ ALL PASS |
| `flink-2.3-poc` | Flink 2.3.0 MiniCluster: §0 `open(OpenContext)`, getTaskInfo()-only, §0/§15.2 `enableAsyncState()` exists + enforced | ✅ ALL PASS |
| `slatedb-verify` | Real SlateDB 0.14.1 native lib (JDK 25): §12.8 clone-restore exactly-once | ✅ ALL PASS |
| **`flink-slatedb-e2e`** | **THE composition: a real Flink `KeyedProcessFunction` (MiniCluster) using SlateDB as per-key state, ONE JVM (JDK 25): §6.1 key-group keys + §6.2 per-key RMW + §6.3 memtable-flush checkpoint + §6.6 clone-restore exactly-once** | ✅ **ALL PASS** |

§16.6 is the e2e result, and it is the main claim of this document. Push `[a,a,b,__BARRIER__,a,c]` through a real keyed operator. Before the barrier, SlateDB holds `{a=2,b=1}`. On the barrier, the operator flushes the memtable and calls `createDetachedCheckpoint`. Then the post-barrier writes `a->3,c=1` become durable. **A restore from that checkpoint gives back exactly `{a=2,b=1}`**: `a=2` and not 3, and no `c` at all. The post-barrier writes are gone, which is **exactly-once, end to end**. §6.1, §6.2, §6.3, and §6.6 work together here, and not one at a time, which closes the gap that §16.5 lists.

### 16.2 FINDING (silent data loss): `flush()` alone is not enough before a checkpoint
With the WAL on, `Db.flush()` is `FlushType::Wal`, and it does NOT move the manifest forward.
A checkpoint pins the *manifest*, and the manifest moves only on a **memtable-to-L0** flush. Measured:
after `put`, then `flush()`, then `createDetachedCheckpoint()`, a reader pinned to that checkpoint **never** saw the key,
across 20 checkpoints in 5s. The source says the same at `db.rs:1735`. **Fix:**
call `flushWithOptions(FlushType.MEM_TABLE)` before you checkpoint. Then every clone-restore check passes.
The clone leaves out the post-checkpoint writes and keeps everything before them. The §6.3 and §13.3 code is updated.
**If you miss this:** every Flink checkpoint pins an empty or stale SlateDB manifest, and the state disappears on restore with no error.

### 16.3 FINDING (this corrects an earlier "showstopper"): Flink runs on JDK 22 and later
The Java version clash is real. The SlateDB FFM binding needs Java 22 or later, and Flink officially supports 17 or 21.
**A workaround exists.** **⭐ Verified 2026-07: EVERY test in this PoC passes on JDK 25**, and not only the FFM ones.
The full sweep on **Temurin 25.0.3**: `flink-1.20-poc` (Flink 1.20.1) ✅, `flink-2.3-poc` (Flink 2.3.0, including
the async-state runtime check) ✅, `slatedb-verify` ✅, and all 15 `flink-slatedb-e2e` mains ✅ (clone-restore,
real recovery, rescale, **savepoint and rescale in one step, §16.18**, hybrid tiering, P=4 parallel, compaction, TTL,
merge and split, fencing, serde, read-your-writes). Both Flink versions compile *and* run on JDK 25 with
`--add-opens java.base/{util,lang,time,util.concurrent}=ALL-UNNAMED`, and the SlateDB native lib loads in the
same JVM. So **SlateDB inside a Flink process does work.** Run the whole cluster on JDK 22 or later.
**The problem (checked against the upstream docs 2026-07):** Flink does **not** support JDK 25. The Flink
2.3.0 [Java compatibility page](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/java_compatibility/)
still lists only **Java 17 (default and recommended)** and **Java 21 (experimental)**. So it works, and nobody supports it.
Pin your JVM. It has since run under load in a shadow deployment, which needed two image fixes: overlay `eclipse-temurin:25-jre-noble`, because no upstream Java 25 Flink image exists, and remove `-Djava.security.manager=allow` from `/opt/flink/bin/config.sh`, because JDK 24+ refuses to start with it. (Earlier drafts called the
version clash a showstopper, from the JVMs in the stock images. That was wrong.)
This is easy to read past, so here it is plainly: **every JVM that Flink officially supports is below what SlateDB needs.**
Flink 2.3.0 lists Java 17 (recommended) and Java 21 (experimental). The shipped SlateDB binding needs 22.
The JVMs that the e2e tests pass on, 22 through 25, all sit outside the Flink list. So you choose between a JVM that Flink
supports and a JVM that SlateDB supports. No version does both.

⚠️ **JDK 21 cannot run this at all.** That matters, because 21 is the current LTS and one of the two
JVMs that Flink lists. All 444 classes in the shipped binding are class-file version 66, and a 21 runtime rejects them
before any code runs: `UnsupportedClassVersionError: io/slatedb/uniffi/Db has been compiled by a more recent
version of the Java Runtime (class file version 66.0) ... up to 65.0`. `--enable-preview` does not help. It opens
preview APIs, and not class-file versions. JDK 21 does ship `java.lang.foreign` as a preview API, but the verifier stops
before it gets there. So the floor is 22, and the target is 25, as the sweep above shows.

### 16.4 Confirmed by running it
- §12.8: a clone from a checkpoint leaves out the post-checkpoint writes and keeps the pre-checkpoint data, so exactly-once holds, if you do the §16.2 memtable flush.
- The §5 API shapes, checked with `javap` on the real JAR. `CloneSourceSpec(String,String,KeyRange)` is a plain constructor, and not a `withCheckpoint` factory. `CheckpointCreateResult.id()` returns a `String`. The builder setters return void, and they do not chain. `AdminBuilder.build()` is synchronous. The async operations return `CompletableFuture`.
- Loading the native lib: the JAR carries one native lib per platform, and it does not unpack them. You must put the lib on `java.library.path` yourself, or call `System.loadLibrary`. The PoC README describes this.

### 16.5 What the PoC did NOT check (still open)
- ~~End-to-end SlateDB embedded in a running Flink job~~ ✅ **DONE, §16.6 / `flink-slatedb-e2e`.**
- ~~Failure and recovery through real Flink checkpointing~~ ✅ **DONE, §16.8 / `FlinkSlateDbRecoveryE2E`.**
- ~~**Rescale** merge loop (§6.4)~~ ✅ **DONE, §16.9 / `SlateDbRescaleE2E`**, for both the downscale multi-source scan-copy and the upscale projection clip.
- ~~**§13 hybrid tiering** (RocksDB hot plus SlateDB cold, demotion timers, write-cold-before-clear-hot)~~ ✅ **DONE, §16.10 / `FlinkHybridTieringE2E`.**
- Nobody measured §8 backpressure, §9 and §9A memory and disk, or §7 compaction under load.
- Nobody benchmarked the §11 operational risks: the S3 bill, the tail latency, the pre-1.0 format stability, and fencing during a concurrent failover.

### 16.8 A real Flink checkpoint, failure, and recovery give exactly-once (`FlinkSlateDbRecoveryE2E`)
The test uses a real `env.enableCheckpointing(250)`, a throttled replayable source, and a `CheckpointedFunction` that keeps the SlateDB checkpoint id in union list state. It threw a `RuntimeException` at record 30, after checkpoint 2 finished. The source rewound to offset 20, and the operator cloned from the stored id. On the replay of records 20 to 60, **every key counted exactly 10**. That is exactly-once.

Running it found two bugs: §16.2, where `flush()` does not commit the manifest, and the fact that `fromData` emits everything at once, so you need a throttled source that checkpoints its offset.

**So:** SlateDB can hold exactly-once Flink keyed state at parallelism 1.

### 16.9 RESCALE: the §6.4 clone + scan-copy merge, both directions (`SlateDbRescaleE2E`)
This test runs the §6.4 one-DB-per-subtask rescale merge with a **real** SlateDB clone, projection, and scan-copy, over the
handle list `(dbName, checkpointId, keyGroupRange)` that Flink union list state carries across a parallelism change.
It uses 400 keys and maxParallelism=128. **DOWNSCALE 3 to 2**, where each new range covers several old ones, so it scan-copies from several sources:
`sub0[0,63]` cloned the base `g3-sub0` (43 keys overlap) and scan-copied 49 more from `g3-sub1`. `sub1[64,127]` took the base `g3-sub2` plus
60 copied keys. **UPSCALE 2 to 4**, where each new range sits inside one old range, so clone plus projection clips it and it scan-copies nothing. The two steps chain, because the upscale
ran on the downscaled generation, which is a clone of a clone (§6.5). **All 5 invariants held in both directions:** no keys
from other ranges, no duplicates, nothing lost (all 400 present), values unchanged, and the right subtask owning each key group.

**Findings:**
- `withProjectionRange` does clip the data, and it works better than the assumption. §6.4 guessed that projection might only
  hide the out-of-range key groups while they sat in shared SSTs, which would make an explicit clip necessary. In practice,
  a full scan of a projection-cloned DB found **zero keys from outside the range**. Projection does limit what a reader can see.
- A chained rescale works. A clone of a clone across repeated rescales kept the partition exact.
- Scope: this tests the *merge algorithm* on faithful inputs. It does NOT run a full Flink
  savepoint, rescale, and restore, which would test Flink's savepoint machinery instead of our merge. Flink's own
  redistribution of operator state across a parallelism change is standard, and it is reliable on its own.

### 16.11 Compaction runs, and no data is lost (`SlateDbCompactionE2E`)
The test forced many small L0 SSTs (`l0_sst_size_bytes=4096`, 20 memtable flushes) with an eager compactor
(`poll_interval="200ms"`), then watched the manifest. **L0 reached a peak of 4 and fell to 0**, while the
`compacted` sorted runs grew to 4 (67KB). The embedded compactor merged L0 into sorted runs while the test ran. **All 2000
keys were still present** afterward, with none lost and none corrupted. So the compaction of §7 runs, and it keeps the data.
API finding: `Settings.set(key, valueJson)` needs **JSON values**. Numbers go in bare (`"4096"`), and durations go in as
quoted strings (`"\"200ms\""`). They are not JSON maps.

### 16.13 ⚡ GARBAGE COLLECTION: orphans are physically deleted, but ~15 min AFTER compaction (`SlateDbGcE2E` / `SlateDbGcLongE2E`)
Running this test corrected an assumption in the design. Compaction rewrites the manifest to drop the old SSTs,
and it does **not** delete the files. A background GC deletes them, and only when (a) `min_age` has passed, (b) the compaction
low-watermark allows it, and (c) neither the latest manifest nor any live checkpoint references the file. I assumed that a small
`min_age` would give quick deletion. **That was wrong.** With `min_age=1s` and an idle DB, GC deleted **nothing** for many
minutes. The SlateDB DEBUG logs and the manifest gave the reason. On **every manifest commit,
the compactor first writes an internal checkpoint that expires in 900s, which is fifteen minutes, hardcoded**
(`compactor_state_protocols.rs:250`, *"so that it's extremely unlikely for the gc to delete ssts out from
underneath the writer."*). That checkpoint pins the manifests that point at the L0s from the compaction, so condition
(c) stays false for about 15 minutes, **whatever `min_age` says**.
- `SlateDbGcE2E` (fast, about 3 min): ✅ It catches the state that explains the delay, while the delay happens. Compaction left
  files behind (**54 on disk against the 5 to 8 that the manifest points at**), the compactor made **12 checkpoints of its own with
  `lifetimeSecs=900`**, and GC was careful and **kept** the orphans inside that window. The 2000 keys stayed intact.
- `SlateDbGcLongE2E` (about 17 min): ✅ It waits for the 900s and watches the files go. The on-disk
  compacted files went **15, then 7 at t+900s, then 4 at t+930s**. It deleted and logged 11 SSTs, settled on the live set, and kept all
  the data. Deletion happens at the checkpoint expiry, and not before it.
- **What this means for Flink:** in steady state, the disk holds the live state **plus about 15 minutes of files that compaction
  already dropped**. You cannot change that 900s window from the Java binding. It is hardcoded, with a TODO in the source
  about a config option. The behavior is safe and deliberately careful. It only returns space more slowly than `min_age` suggests, which
  matters when you size the disk in §9A.

### 16.12 Parallelism, shard-per-bucket, and a shared cache (`FlinkShardPerBucketParallelE2E`), which closes the P>1 gap
This test fills the hole that the other tests left: a REAL Flink job at **parallelism=4** with shard-per-bucket. It uses 16 fixed shards,
where each shard holds 8 key groups and one SlateDB. Each subtask opened the N/P=4 shards that its KeyGroupRange owns, and all the shards on a
subtask **shared one `DbCache`** (§12.7). The results: 4 subtasks ran, with **16 SlateDB instances open at the same time**
in one JVM on the shared Tokio runtime. Each of 800 keys counted **exactly 3**, so the concurrent read-modify-write is
correct and nothing was corrupted. The partition was clean, with no key in two shards. And the key-group to shard to subtask ownership was right (§13.5).
- §4 and §4.1 shard-per-bucket at P>1: N/P instances per subtask, all running at the same time, all exact. ✅
- §12.7 shared cache across instances: the scope ids do not collide. This is confirmed under live concurrent load, and not
  from reading the source, with exact values across 4 shards that share one moka cache per subtask.
- This is the first test of parallelism above 1 with embedded SlateDB.

### 16.10 §13 hybrid tiering: RocksDB (hot) plus SlateDB (cold) in a real operator (`FlinkHybridTieringE2E`)
This test uses a real Flink `KeyedProcessFunction` with the hot state in Flink `ValueState` and the cold state in SlateDB, driven by event
time. The trace: keys build up hot (`cold-A hot=1,2`), then the timer fires and **demotes them in mid-stream** (it writes to
SlateDB first, then calls `hot.clear()`), then a **late touch brings one back from SlateDB** (`hot=3`, which is cold 2 plus 1), then it demotes again.
The diagnostics: **demotions=5, promotions=2**, both above zero, so the tiering ran. And the **final counts under
`(hot∪cold, hot-wins)` are exact** for every key, through the whole demote, promote, and demote cycle.
- §13.4's write-cold-before-clear-hot rule held. Nothing was lost between the tiers.
- §13.4's hot-wins read worked. After a promotion, hot served the key.
- §13.7's demotion by explicit timer fired correctly. It is the only way to demote, because State TTL gives you no callback (§16).
- A timing lesson, again: `fromData` emits everything at once, so event-time timers fire only at close. A demotion in mid-stream
  needed a throttled source plus `setAutoWatermarkInterval(20)`. This is a real trap for event-time tiering.
- Scope: parallelism 1, which makes §13.5's cross-tier key-group alignment automatic. `close()` uses a
  side-map in the test code to apply hot-wins at the end. Real jobs drain hot into cold at a stop or a savepoint.

### 16.7 One more API finding (from running it)
`ObjectStore.resolve` **needs an empty path**. The store is the *root* (`file:///`, `s3://bucket`), and the DB path goes to the *builder* as the db name. `resolve("file:///tmp/x")` fails with *"invalid object store path. provide path to builder instead."* This was checked against the JAR. So write `new DbBuilder(dbPath, ObjectStore.resolve(rootUri))`, and keep the path out of the store URI.

### 16.14 ⚡ MARSHALLING COST: serialization is cheap; async round-trip latency dominates (`SlateDbMarshalBench`)

This bench runs on `memory:///`, where every read is a cache hit. Only the FFI remains, and the storage does not appear. JDK 25, FFM binding, one thread, 20k ops after warmup:

| value size | serial GET (1 await at a time) | pipelined GET (256 in flight) | batched PUT (100/batch) |
|---|---|---|---|
| 16 B | 43.9 µs (23k/s) | **10.3 µs/op (97k/s)** | ~1020 µs/batch |
| 256 B | 49.5 µs (20k/s) | 12.5 µs/op (80k/s) | ~1022 µs |
| 1 KB | 53.7 µs (19k/s) | 13.9 µs/op (72k/s) | ~1021 µs |
| 4 KB | 58.8 µs (17k/s) | 14.2 µs/op (71k/s) | ~1030 µs |
| 16 KB | 63.3 µs (16k/s) | 14.2 µs/op (70k/s) | ~1021 µs |

Three findings:
1. Copying bytes is cheap. A move from 16 B to 16 KB adds only about 4 us/op. A bulk `memcpy` through RustBuffer carries the value, and no code walks it field by field.
2. The round trip per call is the cost. Serial `await(get)` runs about 44 to 63 us, and 256 in flight runs about 10 to 14 us/op. That 3-4x is the fixed price to drive a Rust future across the FFI.
3. The 1 ms per PUT batch is durability, and not marshalling. `await_durable = true` is the default, and it blocks until the WAL flush. Spread over a batch of 100 rows, it comes to about 10 us/row.

A get that misses the cache costs 1 to 10 ms of S3, which is 100-200x the whole cost of the FFI. **What to do:** pipeline your reads or use `WriteBatch`, and you get 70-97k/s. Do not `await` one key at a time, because that caps you near 20k/s. Value size hardly matters below a megabyte.

### 16.15 READ-YOUR-WRITES before any flush (`ReadYourWritesE2E`)

This test checks §6.2: what you can read before a flush. It ran on `memory:///` with no flush at all. All 8 checks passed. A `get` after a `put` sees the newest value. A read-modify-write loop of 500 rounds ended at exactly 500. 2000 keys round-tripped. `scan` returned the unflushed rows in order. And you can read `await_durable=false` writes immediately.

**Visible does not mean durable.** Read-your-writes comes from the memtable. `await_durable` and the flush decide two other things: what survives a crash, and what a separate reader or clone can see. This is the single-writer, single-instance case, which is the Flink keyed-state model.

### 16.16 FLINK OBJECT SERIALIZATION into SlateDB (`FlinkSerdeSlateDbE2E`)

This test checks §6.1a: a Flink `TypeSerializer` puts Java objects into SlateDB's `byte[]`. All 4 checks passed. One POJO round-trips. 1000 POJOs come back field for field after a flush. An object read-modify-write of 50 rounds works. Two traps. Collection fields go through Kryo, so they must be mutable (`ArrayList`, and not `List.of`). And you must use POJOs instead of `record`s, because Kryo and records break on JDK 16 and later. The serialization layer is Flink's own, and the test does not change it.

### 16.17 DB SPLIT + MERGE via RFC-0004 projection & union (`SlateDbMergeSplitE2E`)

**How it works:** projection and union work on the **manifest**, which is the metadata that lists the SSTs and their key ranges. They do not touch the data. No bytes move. The new DB points at the parent's real SSTs through `external_dbs`, plus a checkpoint that keeps them alive, until a later compaction rewrites them.

```
┌────────────────────────────────────────────────────────────────────────────────────┐
│  SOURCE manifest      keyspace a…z      (SSTs = physical files in object store)    │
│    L0 :  [sstA  a‥m]   [sstB  k‥z]                 (L0 may overlap)                │
│    SR1:  [sstC a‥f][sstD f‥p][sstE p‥z]           (sorted run: non-overlapping)    │
└────────────────────────────────────────────────────────────────────────────────────┘

  ══════════════  PROJECTION  (= SPLIT) ══════════════   shallow: NO data copied
        project to [a,k)                     project to [k,z]
               │                                    │
               ▼                                    ▼
┌─────────────────────────────────────┐   ┌─────────────────────────────────────┐
│  shard-lo   visible=[a,k)           │   │  shard-hi   visible=[k,z]           │
│  L0 : sstA → clip [a,k)             │   │  L0 : sstA → clip [k,m]             │
│       sstB  EXCLUDED (k‥z)          │   │       sstB → clip [k,z]             │
│  SR1: sstC[a‥f] sstD→[f,k)          │   │  SR1: sstD→[k,p] sstE[p‥z]          │
│       sstE  EXCLUDED                │   │       sstC  EXCLUDED                │
│  external_dbs → SOURCE              │   │  external_dbs → SOURCE              │
│     {sstA,sstC,sstD}+ckpt           │   │     {sstA,sstB,sstD,sstE}+ckpt      │
└─────────────────────────────────────┘   └─────────────────────────────────────┘

  • SST fully outside range → dropped from the view.  • SST straddling the
    boundary → kept with a visible_range clip (reads/writes outside it fail).
  • Both shards still POINT AT the source's physical SSTs (external_dbs) + a
    pinning checkpoint so the source's files can't be GC'd. Zero bytes copied.

  ══════════════  UNION  (= MERGE) ══════════════   inverse of projection
       shard-lo [a,k)          shard-hi [k,z]        (must be NON-OVERLAPPING
             └───────────┬───────────┘                & ADJACENT; WAL flushed)
                         ▼  validate ranges → merge
┌────────────────────────────────────────────────────────────────────────────────────┐
│  MERGED manifest      keyspace a…z                                                 │
│    L0 / SRs : all surviving views from BOTH inputs, in key order;                  │
│               sorted-run ids REGENERATED (kept unique across sources)              │
│    external_dbs : union of both, DEDUPED by (path, source_checkpoint_id)           │
│                   → SOURCE {sstA,sstB,sstC,sstD,sstE}   (shared, 1 entry)          │
│    last_l0_seq  : max(lo, hi)   ← new writes get higher seq (MVCC safe)            │
│    initialized  : false → caller finalizes checkpoints, then true                  │
└────────────────────────────────────────────────────────────────────────────────────┘
       │  still references SOURCE's SSTs; a later compaction rewrites them
       ▼  into the merged DB's own files, after which the parent refs drop.
```

- **Projection (split):** it drops the SSTs outside the range, and it gives a `visible_range` clip to one that crosses the boundary. Upscale uses this.
- **Union (merge):** it joins manifests that do not overlap and that sit next to each other, deduplicates `external_dbs`, and sets `last_l0_seq=max`. Downscale uses this. ⚠️ You must flush the WAL to L0 first.

Test: it split a 600-key DB by projection into two 300-key shards (✅ exact halves), then unioned them back (✅ all 600 keys correct, merged DB writable). `CloneBuilder.withSource` **adds** sources, so repeated calls give you a union, and `checkpoint=null` clones the latest state. SlateDB enforces the RFC's preconditions: no overlap, adjacent, WAL flushed. This is the clean §6.4 rescale path.

### 16.18 ⭐ REAL Flink savepoint, rescale, and restore FUSED with SlateDB projection/union (`FlinkRescaleSavepointE2E`)

This test runs the SlateDB rescale algorithm **inside a real Flink savepoint and rescale** on MiniCluster (Flink 1.20.1, JDK 25). Union list state carries `dbPath|slateCpId|kgLo|kgHi` across the parallelism changes. On restore, each subtask unions the old shards that it overlaps, through `CloneBuilder.withSource` with projection.
- Run1 at P=2, Run2 at P=4 (up from sp1), Run3 at P=1 (down from sp2).
- Every key counted **exactly 9**, over 3 runs x 3 rounds. **Exactly-once survived two rescales and two savepoints.**

This moves §6.4 from "the algorithm works on its own" to **works inside Flink, end to end**. Scope: one JVM on MiniCluster, `file:///`, and a synchronous union in `initializeState`.

### 16.19 ⭐ RESHARD FROM A RETAINED CHECKPOINT, savepoint NOT required (`FlinkRescaleCheckpointE2E`)

A reshard does not need a savepoint. Flink restores from a retained checkpoint at a new parallelism, and the SlateDB side of the reshard stays the same as with a savepoint.

Method: `RETAIN_ON_CANCELLATION` checkpoints, `cancelJob`, then a restore from `chk-N/_metadata` at the new parallelism.
- Run1 at P=2, Run2 at P=4 (up from cp1), Run3 at P=1 (down from cp2).
- Every key counted **exactly 9**. Exactly-once held both up and down from retained checkpoints.

**What to take away:** on the same version, a retained checkpoint is enough, and it is usually faster than a savepoint. Use savepoints when you need something portable across versions. Scope: the same as §16.18.

### 16.20 SHARED FOYER CACHE across instances, collision-safe (`SlateDbSharedFoyerCacheE2E`)

This test shows that a shared **foyer** cache, which is the default, keeps the entries of different DBs apart. It matches §16.12's moka result. One `FoyerCache(64 MiB)` served 4 DBs, with the same keys but different values per DB, on a cold pass and a warm one.
- Nothing crossed over (`crossContaminated=0`). Every read was correct (`wrong=0 missing=0`). ✅

The block cache keys the entries by `CachedKey{scope_id, sst_id, block_id}`, with one scope per `Db`, so one pool can serve every shard. This is checked on both backends: moka in §16.12, and foyer here.

### 16.21 LOCAL-DISK (object-store) CACHE directory from Java (`SlateDbDiskCacheE2E`)

Java does not bind foyer's disk tier (§9.1b). The local-SSD cache that you can reach is the **object-store disk cache**:
```java
settings.set("object_store_cache_options.root_folder", "\"/mnt/ssd/slatedb-cache\"");
settings.set("object_store_cache_options.cache_puts", "true");
```
Result: SlateDB wrote **768 cache files** under `root_folder`, and every read was correct. ✅ Read the §9A warnings first. The default cap is 16 GiB per DB, so set `max_cache_size_bytes` yourself.

### 16.22 SST COMPRESSION on the object store: default OFF, self-describing, switchable (`SlateDbCompressionE2E`)

Four codecs are compiled in (Snappy, Zlib, Lz4, Zstd), and the default is `None`, which means off. Set the codec through JSON `Settings` with **PascalCase** names:
```java
settings.set("compression_codec", "\"Zstd\"");   // or "Snappy" / "Lz4" / "Zlib" — NOT lowercase
```
Results: on repetitive data, Zstd took the SST bytes from **468,933 down to 45,780, a factor of 10.24**. ✅ A change of codec is safe. Every SST footer records the codec that wrote it, and the read path decompresses per SST instead of by the current setting. A DB that holds SSTs in several codecs reads correctly (0 mismatches). ✅ One catch: a standalone compactor must use the same codec as the writer.

### 16.23 PARKING an idle shard drops its polling bill to zero (`SlateDbIdleShardParkE2E`)

§4.1 says each subtask runs N/P databases and each one polls the manifest whether or not anyone is writing to it. This test closes and reopens one on demand, and measures what that saves. All 15 checks pass.

An **idle open** shard makes **8.0 object-store requests a second** with no user traffic at all, which matches §8.1's model of the 1s manifest poll plus `commit_compacted_interval`. A **parked** shard makes **0** over the same window. Projected onto one task: N=16 goes from 128 req/s to 8, and N=64 from 512 to 8.

Parking has to flush the memtable first. `park()` calls `flushWithOptions(MEM_TABLE)` and then `close()`, and the test asserts that writes never explicitly flushed still come back after two park/unpark rounds. Skip that flush and this is §16.2's silent data loss through another door.

Unparking is a plain sequential open on the same path. That is a different thing from §17.9's two concurrent writers, so nothing gets fenced. Every one of 300 pre-park keys came back. The reopened handle starts **cold**: the first read pass over those keys cost 100 object-store requests where a warm pass costs 0, because a new `DbCacheWrapper` takes a fresh `scope_id` (§9.1a). One unpark costs about what **12.5 s of idle polling** costs, so parking pays back in seconds.

A parked shard is still reachable through `Admin`, which is what makes §17.2's lifecycle work on one. With no `Db` open at all, its pinned checkpoint is still listed, `refreshCheckpoint` really moves the expiry (`null` to a timestamp), and the pin still clones to full state, so a parked shard can be restored from without waking it. Doing all that through `Admin` does not poison the next writer open.

### 16.24 REOPEN LATENCY: what an unpark costs, and what it scales with (`SlateDbReopenLatencyBench`)

Local `file://`, so these are a floor with no network in them. 20 samples per config after 3 warmups.

Reopening the `Db` is **p50 7.6 ms, p90 16.8 ms** at 32 SSTs. A full unpark to first write is **p50 116 ms**, and the first `put` is most of that, because it waits out a `flush_interval` tick (§16.25). `DbBuilder.build` dominates; `ObjectStore.resolve` and `AdminBuilder.build` are both p50 0.0 ms.

⚡ **Open latency tracks manifest bytes, and the request count stays flat as state grows.** The manifest is one object listing every live SST, so more state makes that object bigger and leaves the request count where it was:

| live SSTs | manifest | open p50 | requests, 1st open |
|---|---|---|---|
| 1 | 0.3 KB | 7.6 ms | 28 |
| 32 | 3.9 KB | 8.6 ms | 26 |
| 128 | 15.3 KB | 9.4 ms | 25 |
| 512 | 61.8 KB | 22.2 ms | 25 |
| 2048 | 247.8 KB | 129.7 ms | 26 |

A 2048x state increase moves latency 17x and requests not at all. Projected onto S3 at 20 ms RTT that is roughly 510 to 590 ms, and about 1.3 s at 50 ms RTT, which is a worst case twice over: it charges a full serial round trip for requests that partly run concurrently.

⚡ **Requests per open grow as opens accumulate on one path.** Same database, **26 requests on the first open and 52 by open #23**. Each open leaves manifest objects behind and the next one lists more of them. Park/unpark writes about 3 manifest objects and 2 WAL objects per cycle, and 40 cycles took the path from 35 to 155 manifest objects. Open stays fast anyway, because it reads only the newest manifest, and open latency did not drift over those 40 cycles (11.4 ms to 8.4 ms). The default GC took that 155-object pile back down to 1 at t+6m. So do not disable GC on a path you park often.

### 16.25 BUFFER-AND-BATCH against write-one-at-a-time (`SlateDbBatchWriteBench`)

Six write shapes, 20,000 keys of 100 B each, all ending at the same memtable flush. The per-key durable shape writes only 100, because every one of its writes waits out a 100 ms tick.

| shape | per key | keys/s | requests |
|---|---|---|---|
| per-key put, `awaitDurable=true` | 103,504 us | 10 | 237 |
| per-key put, `awaitDurable=false` | 71.3 us | 14,032 | 38 |
| `WriteBatch(500)`, `awaitDurable=false` (this backend) | 5.0 us | 198,333 | 9 |
| `WriteBatch(500)`, `awaitDurable=true` | 200.8 us | 4,980 | 99 |
| per-key, 256 in flight, `awaitDurable=false` | 12.0 us | 83,619 | 13 |
| per-key, 256 in flight, `awaitDurable=true` | 406.4 us | 2,461 | 191 |

**Batching is worth about 14x. Not awaiting durability per write is worth about 1,450x.** Both matter, in that order, and the second is the finding. Batching also cuts object-store requests: 9 against 38 for the same 20,000 keys.

⚡ **The 100 ms per awaited write is `flush_interval`. It is a wait, and no work happens in it.** A serial awaited put costs 97.4 ms at `flush_interval` 100ms, 24.0 ms at 20ms, and 6.3 ms at 5ms. It tracks the setting exactly, which is why the two ways around it both work: one tick covers a whole batch (200.8 us/key), or overlap the waits (406.4 us/key at 256 in flight). This is §16.14's "~1 ms per PUT batch" seen from the other end, and it confirms §17.7's advice.

⚡ **Batch size stops paying at a few hundred keys.** 100 keys/batch is 2.5 us/key and 20,000 is 2.9 us/key, so 40x the buffer buys nothing. A few hundred is the whole win, which is what the executor's batch already is.

⚡ **With the WAL off, `awaitDurable=true` never resolves on its own.** There is no WAL flush tick to wait for. The database is healthy and non-durable puts on the same handle keep working; the wait sits there until a `MEM_TABLE` flush releases it. So §5E's "WAL off" and `awaitDurable=true` do not combine. With the WAL on, a tick makes a deferred batch durable without anyone asking, so an unclean close 150 ms later keeps it, and a clean `shutdown()` drains it. An unclean close is at least all-or-nothing: over four runs a 1000-key batch came back 0 or 1000 and never a partial count. A 5000-key batch survived a close and reopen whole.

⚠️ Check 7 of 15 is noise-bound and it is the one to ignore. It asserts a batch of 1 performs like a per-key put, which it does, but batch-of-1 measured 44.6 us/key on one run and 227.8 us/key on another against a 71 to 86 us/key baseline, so the assertion's 60% band catches the local store's variance rather than a behaviour change. The other 14 checks are stable across runs.


⚠️ **The 256-in-flight rows use 20,000 distinct keys.** In-flight writes to the same key are a different case: under backpressure SlateDB can apply them out of order (§6.2, §16.26), so they need to wait for each other.

### 16.26 LEARNED FROM A PRODUCTION-SHAPED MODULE and its shadow deployment

This POC became a keyed-state module on SlateDB **0.17.0** and Flink 2.x on JDK 25, which runs as the state layer of a shadow deployment of a stateful streaming job. These are the findings from building and running it that change something in this doc.

**Bugs found by running it.** Each has a regression test in the module.

| Bug | What happened | Fix |
|---|---|---|
| Same-key write reordering | Under backpressure (unflushed bytes above `max_unflushed_bytes`), concurrent unawaited writes to one key were applied out of order, with no error. 1,000 puts to one key ended at 686, 211, 113 or 494 instead of 999. | Send a write for a key only after the previous write to that key completes. Batches wait on all their keys. Different keys do not wait. |
| Common-pool stalls | Without an `Executor`, every future completed on `ForkJoinPool.commonPool()`, shared by all slots and the rest of the JVM. With that pool blocked, a running job completed 0 of 100 records. | One dedicated `ForkJoinPool` with `max(2, CPUs)` threads per JVM, passed to every native call. |
| Checkpoint skipped in-flight work | An async step that had already emitted its result, or was replaced by a timeout fallback, could still be writing when the barrier passed. | The barrier waits for every step. `checkpoint` waits for pending writes before the flush and fails every later checkpoint once a write has failed. A step past the op timeout fails the checkpoint. |
| Sweep deleted a generation still needed | The stale-generation sweep protected only the shard's own clone sources. After a scale-up with expired pins (job stopped longer than the checkpoint lifetime), one subtask deleted a generation another subtask had to clone from. | Skip every generation referenced by any handle in the restored checkpoint. |

**Config incidents.**
- A store URL with a path fails on `s3://` too (`invalid object store path. provide path to builder instead`). Use a root URL plus a separate db path prefix. The module rejects a path at submit.
- A 10 s `manifest_poll_interval` on one state made checkpoints of the whole function take 30-60 s (§8.1). The module pins 1 s.
- A checkpoint lifetime shorter than 1 hour raced the checkpoint interval and let GC delete a checkpoint that Flink still considered restorable. The module enforces a 1-hour floor (§15.7d).

**Design choices that held up.**
- One SlateDB database per subtask, covering its whole key-group range, under `<db-path-prefix>/<stateName>/shard-NNNNN/<generation>`. Restore clones a new generation from the handles that overlap the subtask: one handle clipped on scale-out, several merged on scale-in. An end-to-end test rescales it 1→2→4→8→4→2→1.
- Keys are `keyGroup (2 bytes, big-endian) | stateId (1 byte) | key`. Map state inserts an unsigned 2-byte key length before the key and appends the map key, so a prefix scan for `"a"` cannot match `"ab"`. A NUL delimiter would break, because real keys can contain NUL.
- Map keys are strings. Protobuf serialization is not canonical, so protobuf message keys can miss on lookup.
- A state's kind (value or map) is part of its on-disk format. Switching kinds under the same name restores cleanly and then misses on every read.
- Reads go to SlateDB on every event. A RocksDB read cache with an async-lookup split was built, measured and removed (§13).
- `notifyCheckpointComplete` prunes down to the retained count, gives up on a delete after 3 failures instead of failing the job, then refreshes the surviving pins to the full lifetime.
- An empty handle list on restore fails the job. It means the operator state was lost.
- Flink's `AsyncWaitOperator` was forked to drain its queue in `prepareSnapshotPreBarrier`, because its in-flight records carry no key group and can land on the wrong subtask after a rescale (§6.2).

**Packaging and runtime.**
- The binding never extracts its native. Set `-Duniffi.component.slatedb.libraryOverride` or `java.library.path`. The linux natives need glibc 2.34+. Only one classloader can load the native, so a job on an image that already has the binding in `/opt/flink/lib` must not shade it (§5.1).
- JDK 25 images: there is no upstream Java 25 Flink image, so overlay `eclipse-temurin:25-jre-noble`, and remove `-Djava.security.manager=allow` from `/opt/flink/bin/config.sh`, which JDK 24+ refuses to start with.
- Build: Gradle 8.14.3+ for a JDK 25 toolchain, Lombok 1.18.46+, jacoco 0.8.14+, and ASM 9.8+ for Shadow relocation (Shadow 8.1.1's ASM cannot read class-file version 69).
- Settings changed between 0.14.1 and 0.17.0. For example, 0.17.0 has no object-store cache `cache_puts` (§9.1c, §16.21). The module sets `cache_on_flush` and `cache_on_compaction` instead. The module tests its settings mirror against `Settings._default()` in both directions, so an upgrade that adds, removes or changes a setting fails the build.
---

## 17. RFC-Sweep Gaps & Corrections

A one-by-one read of all 28 SlateDB RFCs found gaps that a search by question would have missed. **[VERIFIED]** marks the items confirmed against the 0.14.1 source or JAR. **[RFC]** marks the items that only the RFC states, so check them yourself first.

### 17.1 ⚠️ The object store MUST support conditional writes (RFC 0001): **[VERIFIED]**, and it gates adoption
Manifest CAS and single-writer fencing both need `put_if_not_exists` or `If-Match`. **AWS S3 got conditional PUT only in Aug 2024**, and older or on-prem stores can lack it. RFC 0001 sketches a DynamoDB or MySQL transaction store as a fallback.
- **The blind spot:** every PoC ran on `file:///` or `memory:///`, where CAS costs nothing, so nobody **tested this**. Confirm that your store does conditional writes before you commit.

### 17.2 Nothing manages detached-checkpoint lifetime (RFC 0004/0005), and it is a hole in exactly-once
§6.3 makes one checkpoint per Flink barrier, and then it forgets the checkpoint:
- An expired checkpoint makes the state unrecoverable. If the SlateDB checkpoint expires before Flink restores, the clone has no source. Use `lifetime=None` or `refreshCheckpoint`.
- Checkpoints with no expiry collect forever, and each one holds SSTs alive. You must `deleteCheckpoint` the old ones, in step with Flink's retained-checkpoint count.
- Old DB generations also collect. Clone-on-restore makes a new DB every time, and the old ones need `Db::destroy`. **[RFC]**
- **Iterators go bad (RFC 0005):** a checkpoint that expires during a scan throws `InvalidatedIterator`. Scans get no snapshot isolation, so a rescale MUST read through a `DbReader` pinned to a checkpoint. **[RFC]**

The backend of §15.7d does the first two, on a `refreshCheckpoint` rate-limited by `checkpoint.refresh-fraction` and a `deleteCheckpoint` per subsumed, aborted or superseded Flink checkpoint, plus a sweep for the pins a crash orphans. The third stays open, and the reason has narrowed: `Db::destroy` is a Rust method with no uniffi binding, and no method in the 285 classes of 0.14.1 deletes a database, a key range, or lists a prefix. An old generation's pins can be released, so compaction drops its SSTs; the directory needs a store lifecycle rule.

None of this needs a `Db` open. §16.23 refreshed the pin of a closed database through `Admin` alone and then cloned it to full state, so the lifecycle also covers a parked shard, or a database whose writer died.

### 17.3 The big-endian key-group prefix is mandatory (RFC 0016 was REJECTED) **[VERIFIED]**
SlateDB **rejected** custom comparators, so it sorts bytes lexicographically, and it always will. The key-group prefix **must be big-endian**, or the byte ranges stop being contiguous. Little-endian puts key group 256 before key group 1. Rescale, projection, and prefix bloom filters all depend on this. Flink's own serialization is big-endian for the same reason.

### 17.4 Segment-oriented compaction, a third layout (RFC 0024) **[VERIFIED]** and bound
§4 leaves out a third option: **one DB per subtask, where each key-group bucket is a *segment* derived from the prefix.** Java binds `withSegmentExtractor`. It removes the N/P multiplier, because you get one manifest, one WAL, and one compactor per subtask. You keep per-segment L0 backpressure and an atomic segment drop (`DrainSegmentSpec`). Catches: the DB **fixes the extractor at creation**, per-segment retention needs a Rust scheduler that you write, and the DB is still single-writer.

### 17.5 No plan for observability or metrics (RFC 0021) **✅ CLOSED, see §18**
This is done. §18 gives the real 0.14.1 metric list of 43 names, several of which the RFC named wrongly, plus the Flink wiring code. The default recorder does **nothing**. You get no metrics until you call `withMetricsRecorder`.

### 17.6 TTL from Java reclaims space lazily; it does NOT expire on read (RFC 0003/0017) **[VERIFIED, `SlateDbTtlE2E`]**
The binding has `putWithOptions(PutOptions{ttl})`. **But a `get` after the TTL passes still returns the value.** Expiry happens only when a compaction *merge* rewrites the SST. So SlateDB's TTL frees space eventually, and it never filters reads. That makes it weaker than Flink State TTL. A Flink cold tier must check expiry itself (§13.7). The TTL uses wall-clock time only: no event time, no `OnReadAndWrite` refresh, and no way to inject a `clock`. Your own compaction filters (RFC 0017) are still unbound.

### 17.7 `await_durable=true` is less mandatory than §7.3 said (RFC 0008)
The memtable flush on the barrier is the real durability point. `await_durable=false` plus that flush is still exactly-once, and it is much faster. Writes group-commit every `flush_interval` (100ms). If WAL writes keep failing, the DB goes **read-only and stays read-only**, which is worse than backpressure. §16.25 measured the difference at about 1,450x, and found that the 100 ms is the `flush_interval` setting itself and not I/O. It also found that `await_durable=true` never resolves at all with the WAL off, which rules out combining this with §5E's WAL advice.

### 17.8 Put the WAL on a fast store (RFC 0009) **[VERIFIED]**, `withWalObjectStore` is bound
Point the WAL at **S3 Express One Zone** with `withWalObjectStore` to save about 1ms per write. The trade is durability in one AZ, which is acceptable, because Flink replays anything not yet checkpointed.

### 17.9 What errors mean (RFC 0007) **[VERIFIED]**, `CloseReason.Fenced`
A fenced subtask gets `Error.Closed{reason=Fenced}`. The handle is dead, so fail the task. For the rest: **retry** on `Unavailable` and `Transaction`, and treat `Closed`, `Data`, and `Internal` as **fatal**. `Error` is `#[non_exhaustive]`, so you need a default branch that treats an unknown error as fatal.

### 17.10 Smaller items (check before you use them)
- CDC through `WalReader` (RFC 0019) [VERIFIED] is in the binding. It is a second route to exactly-once, next to clone-restore.
- Cache warming (RFC 0023) [RFC]: `warm_sst` and `evict_cached_sst` would cut the cold-read latency after a clone or a rescale. Check whether the binding has them.
- Prefix filters (RFC 0022) [RFC]: bloom filters help `scan_prefix` only, and they do not help a range `scan`. A sidecar compactor must use the same `withFilterPolicies` AND the same merge operator, or the results come back wrong with no warning.
- Custom merge from Java (RFC 0006) [RFC]: nobody has checked whether you can give it a Java merge function. If you cannot, sidecar compaction (§7) will not work with merge-based read-modify-write.
- Transactions (RFC 0011) [RFC]: the docs list `begin` and SSI as shipped, and nobody tried them here. Check them before you build on them. Long transactions expire on their own, and they use memory (§9).
- Subcompactions (RFC 0028) [RFC, after 0.14.1]: `max_subcompactions` (default 4) x `max_concurrent_compactions` comes to about 16 CPU threads per DB. Lower it when you embed.
- Per-subtask size (RFC 0020) [RFC]: `manifest()` and `estimate_size()` measure the DB size with no I/O. They are probably Rust-side only.

### 17.11 Covered elsewhere, and not gaps
Compaction (§7 and §8), checkpoints, clone, projection and union (§6.4, §6.6, §16.17), the on-disk formats (§5C), FFM and Panama (§16.3), memory (§9), marshalling (§16.14), read-your-writes (§16.15).

### 17.12 Two of these got tested by running
- §17.9 fencing, CONFIRMED: the second writer fences the first, and the first gets `Error.Closed{reason=FENCED}`.
- §17.6 TTL, CORRECTED: the doc assumed that values expire on read. The test showed that `get` still returns expired values, and that only a compaction merge drops them.

---

## 18. Observability: SlateDB metrics & Flink wiring (✅ `SlateDbMetricsE2E`)

The real 0.14.1 list holds **43 names and 125 label series**, dumped from `DefaultMetricsRecorder.snapshot()`. The RFC named several of them wrongly.

**⚠️ The default recorder does nothing.** You get no metrics until you call `DbBuilder.withMetricsRecorder(...)`.

### 18.1 The metrics to watch (names checked)

| Metric (`slatedb.*`) | Type | Watches | Risk |
|---|---|---|---|
| `db.l0_sst_count` | gauge | L0 growth, which shows how near a write stall is | §8 |
| `db.l0_stall_count{type}`, `db.backpressure_count` | counter | the writes that stall | §8, §8.1 |
| `db.total_mem_size_bytes`, `db.wal_buffer_estimated_bytes` | gauge | native memory growth outside the heap | §9 silent OOM |
| `db.write_ops`, `db.request_count{op}` | counter | read and write throughput (op = get/put and so on) | none |
| `db.wal_flush_bytes`, `db.l0_flush_bytes`, `db.immutable_memtable_flushes` | counter | the flush volume and the flush rate | §7 |
| `db_cache.access_count{entry_kind,result=hit\|miss}` | counter | **cache hit rate for blocks and metadata** (8 series: block, index, filter, and stats, x hit and miss) | §9 |
| `db.sst_filter_{positive,negative,false_positive}_count{kind}` | counter | whether the bloom filters do useful work | §5B |
| `compactor.running_compactions{worker_id}` | up-down | the number of compactions that run at once, or that are stuck | §8 |
| `compactor.last_compaction_timestamp_sec`, `compactor.total_throughput_bytes_per_sec`, `compactor.bytes_compacted{worker_id}` | gauge/counter | **the compaction lag** | §8, §16.13 |
| `gc.deleted_count{resource}`, `gc.count` | counter | whether GC does any work (§16.13) | none |
| `object_store.request_count{api,component,op,store_type}` | counter | **the number of S3 requests, which is the bill** | §11 |
| `object_store.request_duration_seconds{...}` | **histogram** | **S3 latency, with the p99 and p999 tail** (min, max, sum, count, buckets) | §11 |
| `object_store.error_count{...}` | counter | S3 errors and retries | §11 |

### 18.2 Wire it into Flink: poll the snapshot into a MetricGroup

`snapshot()` and `metricByNameAndLabels(name, labels)` give you a `Metric`, which holds a sealed `MetricValue`. `.v1()` returns a `Long` for Counter, Gauge, and UpDownCounter, and `Histogram.v1()` returns a `HistogramMetricValue`. Register Flink gauges that read from the recorder on each scrape:

```java
// in open(): one recorder per subtask's DB
DefaultMetricsRecorder rec = new DefaultMetricsRecorder();
new DbBuilder(dbName, store).withMetricsRecorder(rec) /* ...settings... */;
Db db = await(builder.build());

MetricGroup mg = getRuntimeContext().getMetricGroup().addGroup("slatedb");
mg.gauge("l0_sst_count",   () -> longOf(rec, "slatedb.db.l0_sst_count"));           // gauge
mg.gauge("mem_size_bytes", () -> longOf(rec, "slatedb.db.total_mem_size_bytes"));   // gauge → OOM watch
mg.gauge("backpressure",   () -> longOf(rec, "slatedb.db.backpressure_count"));     // counter → stall watch
mg.gauge("compaction_age", () -> System.currentTimeMillis()/1000
                                  - longOf(rec, "slatedb.compactor.last_compaction_timestamp_sec")); // lag(s)
mg.gauge("cache_hit",  () -> labeled(rec, "slatedb.db_cache.access_count", "result","hit"));
mg.gauge("cache_miss", () -> labeled(rec, "slatedb.db_cache.access_count", "result","miss"));

static long longOf(DefaultMetricsRecorder r, String name) {
    Metric m = r.metricByNameAndLabels(name, List.of());
    if (m == null) return 0L;
    MetricValue v = m.value();
    if (v instanceof MetricValue.Gauge g)          return g.v1();
    if (v instanceof MetricValue.Counter c)        return c.v1();
    if (v instanceof MetricValue.UpDownCounter u)  return u.v1();
    return 0L;
}
static long labeled(DefaultMetricsRecorder r, String name, String k, String val) {
    Metric m = r.metricByNameAndLabels(name, List.of(new MetricLabel(k, val)));
    return (m != null && m.value() instanceof MetricValue.Counter c) ? c.v1() : 0L;
}
```

Use one recorder per subtask. Flink's subtask index keeps the names apart for you. The other option is your own `MetricsRecorder`, which pushes instead of waiting for a poll. It needs more code, and it costs a UniFFI callback each time.

Two corrections to the sketch above, from building it for real (§15.7d). The `labeled` helper is wrong for `db_cache.access_count`, because `metricByNameAndLabels` matches the label list as given and that series carries two labels: passing `result=hit` alone returns null, and passing both in the wrong order returns null just as quietly. Scan `metricsByName` and match the labels yourself. And a lambda returning a primitive fits both `Supplier<Long>` and a double-returning `Gauge`, so a `gauge` helper cannot be overloaded on the return type; give the double version its own name.

---

## 19. Two Ways to Use SlateDB with Flink

Everything above this section is the manual route: a `KeyedProcessFunction` opens SlateDB itself and writes its own keys. The other way is the pluggable state backend, `SlateDbKeyedStateBackend`, which owns the database on the application's behalf and exposes Flink's normal `ValueState`/`MapState` API instead of making you write your own. Both live in this repo, the manual route in `flink-slatedb-e2e`, the backend in `flink-slatedb-backend`, and both recover from a lost Flink checkpoint the same way underneath: clone the newest consistent SlateDB checkpoint into a fresh generation, never reopen the old one as a writer.

| | Backend route | Manual route |
|---|---|---|
| Who owns the DB | `SlateDbKeyedStateBackend` | your `KeyedProcessFunction` |
| Key layout | backend's, via a state-id map | yours |
| Path scoped by JobID | yes | no, you choose it |
| Pin id stored in | Flink handle metadata | operator union list state |
| Lost-checkpoint recovery | needs an in-DB registry (backend plan) | needs named pins only (this plan) |
| Exactly-once on failover | yes, via clone-restore | yes, via clone-restore |
| After a bootstrap | at-least-once, no timers | at-least-once, no timers |
| Flink state API | full, async | none; you write your own |

The manual route recovers more cheaply for a plain reason: the application already knows what its own keys mean, so a bootstrap needs no name-to-id map and no in-database registry, only a name on the pin itself (`flink-slatedb-backend/MANUAL-KEYED-FUNCTION-PLAN.md`). The backend route hides its key layout behind a state-id map that only the Flink checkpoint carries, so the same bootstrap needs a registry written inside the database to replace what `_metadata` used to hold (`flink-slatedb-backend/BOOTSTRAP-RECOVERY-BACKEND-PLAN.md`). Losing `_metadata` costs the same thing either way: source offsets, every other piece of operator state, and Flink timers are gone. A bootstrap in either route means at-least-once with no timers, not the exactly-once guarantee a live restore gives you. The same stable, JobID-independent paths that buy the manual route this cheap recovery are what let a chain of bootstraps collide on checkpoint ids in the first place: the backend route's paths are JobID-scoped, so each bootstrap names its source lineage explicitly and never had this problem.

Pin names on the manual route now carry a lineage base (`flink-cp-<lineageBase + flinkCheckpointId>`), so a chain of bootstraps shares one monotonic id space instead of each fresh job submission restarting Flink's own counter from 1 and colliding with an earlier lineage's ids. Pins are also retained only K-deep per shard, deleted in `notifyCheckpointComplete`, with K coupled to `state.checkpoints.num-retained` — set K any lower and eviction can delete the pin behind a checkpoint Flink can still restore from. A savepoint doesn't touch this bookkeeping at all, so it ages out of the K-window exactly like any other checkpoint pin; a job holding one open for a long time needs a bigger K or should resubmit from it right away.

## Appendix A: Where these claims come from
- API: `bindings/uniffi/src/{db,admin,builder,db_cache,settings}.rs`
- Defaults: `slatedb/src/config.rs`, `db_cache/mod.rs`, `db/builder.rs`
- Version: slatedb 0.14.1 (2026-07-01)
- Behavior: RFCs 0002/0004/0024/0025, checked against the shipped code

---

## Appendix B: References

Pin the SlateDB source at the `v0.14.1` tag. The Flink links point at release-1.20 and release-2.3.

### SlateDB
- crates.io: https://crates.io/api/v1/crates/slatedb
- docs.rs: `Db`, `admin`, `config::Settings`, `CompactorOptions`, `CloneSourceSpec`, `CloneBuilder`, `ObjectStoreCacheOptions`
- Binding source: `bindings/uniffi/src/{db,admin,builder,db_cache,settings,types,runtime}.rs`, `Cargo.toml`
- Core source: `slatedb/src/{config,db_cache/mod,db/builder,db_cache/moka}.rs`, `slatedb/Cargo.toml`
- Docs: `bindings/java/README.md`, `website/.../docs/{get-started,design,operations}/`
- RFCs: 0002 (compaction), 0004 (checkpoints), 0011 (transactions), 0024 (segments), 0025 (distributed compaction), 0027 (object-store cache)

### Apache Flink
- ProcessFunction sync guarantee: [1.20](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/operators/process_function/) / [2.3](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/process_function/)
- State & TTL (1.20): https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/state/
- Async state / ForSt (2.3): https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/state_v2/
- Stateful stream processing (barriers): https://nightlies.apache.org/flink/flink-docs-master/docs/concepts/stateful-stream-processing/
- RuntimeContext API: [1.20](https://nightlies.apache.org/flink/flink-docs-release-1.20/api/java/org/apache/flink/api/common/functions/RuntimeContext.html) / [2.3](https://nightlies.apache.org/flink/flink-docs-release-2.3/api/java/org/apache/flink/api/common/functions/RuntimeContext.html)
- MailboxExecutor (1.20): https://nightlies.apache.org/flink/flink-docs-release-1.20/api/java/org/apache/flink/api/common/operators/MailboxExecutor.html

