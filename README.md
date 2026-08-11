# flink-slatedb-poc

Runnable Maven projects that verify the SlateDB-in-Flink design claims.
No Docker; just `mvn` + local JDKs. The full design doc is below ("Design Doc" section).

All modules **PASS** on this machine (see "Results").

## Layout

| Module | Verifies | Compiles on | Runs on |
|---|---|---|---|
| `flink-1.20-poc` | Flink **1.20**: §3 KeyGroupRange reconstruction, §0 `open(Configuration)` + RuntimeContext getters, §13.5 key-group ownership | JDK 11 | JDK 11 (also 25) |
| `flink-2.3-poc` | Flink **2.3**: §0 `open(OpenContext)`, getTaskInfo()-only, §0/§15.2 `enableAsyncState()` exists and is runtime-enforced | JDK 17 | JDK 17 (also 25) |
| `slatedb-verify` | SlateDB correctness: §12.8/§6.6 clone-from-checkpoint exactly-once, **§6.3 memtable-flush finding** | **JDK 22+** only | **JDK 22+** only |
| `flink-slatedb-e2e` | **20 mains**: real Flink `KeyedProcessFunction` + SlateDB in one JVM — clone-restore, checkpoint+failure+recovery, §6.4 rescale (savepoint §16.18 + retained-checkpoint §16.19), §13 hybrid tiering, §7 compaction, §4/§4.1/§12.7 parallel shard-per-bucket (P=4), shared foyer cache (§16.20), disk cache (§16.21), SS16.22 compression, serde, TTL, fencing, metrics | **JDK 22+** | **JDK 22+** (Flink on JDK 25) |
| `slatedb-jna-j11` | §17: Java-22 floor is a **packaging** choice — native lib runs on **JDK 11/17/21/25** via **Kotlin/JNA** binding. §17.3a: JDK **21** is where this matters (shipped FFM binding cannot load there) | JDK 11 | **JDK 11, 17, 21, 25** |
| `flink-slatedb-backend` | §15.7: real `AsyncKeyedStateBackend` for Flink 2.x. Phase 1 (§15.7a): factory registration via `StateBackendLoader` reflection, config resolution, 17 checks. **Phases 2-7 (§15.7c): MiniCluster job keeps async `ValueState` in SlateDB, checkpoints, cancels, restores with counters intact** — 199-byte pointer handles, per-subtask clone with key-group projection, `CLAIM` mode required | **JDK 22+** | **JDK 22+** |

`slatedb-verify` and `flink-slatedb-e2e` require **JDK 22+**: `slatedb-uniffi:0.14.1` is compiled to Java 22 (class version 66, FFM API). JDK 11/17 `javac` cannot read those class files. SlateDB comes from Maven Central as a normal dependency. The floor is not fundamental: `slatedb-jna-j11` reaches the same native library through JNA and runs on JDK 11 (§17).

## Prerequisites

- Maven 3.9+
- JDKs: **11** (for 1.20), **17** (for 2.3), and **22+** (for SlateDB; tested with Temurin **25**).
  Install 25 via: `sdk install java 25.0.3-tem`
- First build downloads Flink (~200MB) and slatedb-uniffi (~55MB fat multi-platform JAR) from Maven Central.

## Run

### 1. Flink 1.20 design checks (JDK 11)
```bash
cd flink-1.20-poc
export JAVA_HOME=~/.sdkman/candidates/java/11.0.26-tem
mvn -q compile
mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt
"$JAVA_HOME/bin/java" -cp "target/classes:$(cat cp.txt)" io.slatedb.flink.poc.FlinkKeyedStatePoc
```
(`exec:java` does NOT work for the MiniCluster job due to a classloader issue; use plain `java` as above.)

### 2. Flink 2.3 async-state checks (JDK 17)
```bash
cd flink-2.3-poc
export JAVA_HOME=~/.sdkman/candidates/java/17.0.15-tem
mvn -q compile
mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt
"$JAVA_HOME/bin/java" -cp "target/classes:$(cat cp.txt)" io.slatedb.flink.poc.Flink23AsyncStatePoc
```

### 3. SlateDB clone-restore exactly-once (JDK 22+)
The native lib is bundled in the JAR but not auto-extracted; extract it and point `java.library.path` at it:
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

### Bonus: prove Flink runs on JDK 22+ (so SlateDB + Flink can share one JVM)
Both Flink projects also run on JDK 25 with module flags. This is what makes in-process SlateDB+Flink possible:
```bash
export JAVA_HOME=~/.sdkman/candidates/java/25.0.3-tem
"$JAVA_HOME/bin/java" --add-opens java.base/java.util=ALL-UNNAMED \
  --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.time=ALL-UNNAMED \
  -cp "target/classes:$(cat cp.txt)" io.slatedb.flink.poc.<MainClass>
```

### 4. SlateDB on JDK 11 via the JNA binding (§17)
Proof the Java-22 floor is removable. Uses the Kotlin/JNA binding checked into `slatedb-jna-j11`; reuses the
same published native lib (no Rust toolchain to run). Runs unchanged on JDK **11, 17, 21, and 25**:
```bash
cd slatedb-jna-j11
mkdir -p native && (cd native && unzip -oj \
  ~/.m2/repository/io/slatedb/slatedb-uniffi/0.14.1/slatedb-uniffi-0.14.1.jar \
  'darwin-aarch64/libslatedb_uniffi.dylib')   # linux: linux-x86-64/libslatedb_uniffi.so
export JAVA_HOME=~/.sdkman/candidates/java/11.0.26-tem   # or 17.0.15-tem, 21.0.12-tem, 25.0.3-tem
mvn -q clean compile
mvn -q exec:java -Djna.library.path="$PWD/native"
# → RESULT: PASS — SlateDB (JNA binding) ran real ops + checkpoint on Java 11.0.26
```
(No `--enable-native-access` / `--add-opens`; those are FFM-only, and JNA needs neither.)

## Results (verified on this machine)

⭐ **Full JDK-25 sweep (2026-07):** every test runs green on **Temurin 25.0.3** (Flink 1.20.1 + 2.3.0, all SlateDB/e2e tests) with `--add-opens`. Backs §16.3: in-process SlateDB + Flink coexist on one JVM. JDK 25 is empirically working but officially unsupported by Flink (2.3 docs cap at 17/21).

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
                     TTL PASSED ✅  (§18.6 native TTL — ⚡ FOUND: lazy compaction-reclaim, NOT read-time expiry; corrected a wrong "correction")
                     FENCING PASSED ✅  (§18.9 2nd writer fences 1st → Error.Closed{reason=FENCED} "detected newer DB client")
                     RESCALE+SAVEPOINT PASSED ✅  (§16.18 REAL Flink savepoint→P2→P4→P1 rescale fused w/ SlateDB projection+union; exactly-once, every key=9)
                     RESCALE+CHECKPOINT PASSED ✅  (§16.19 REAL Flink RETAINED-CHECKPOINT→P2→P4→P1 rescale, NO savepoint; SlateDB union/projection; exactly-once, every key=9)
                     SHARED-FOYER-CACHE PASSED ✅  (§16.20 one FoyerCache backs 4 DBs; same keys/diff values → each reads its own; scope_id collision-safe)
                     DISK-CACHE PASSED ✅  (§16.21 object_store_cache_options.root_folder from Java → 768 SST cache files on local SSD; reads correct)
                     COMPRESSION PASSED ✅  (§16.22 default OFF; Zstd shrinks SST bytes 10.24× on 'S3'; codec per-SST + self-describing → switching never breaks old files)
                     METRICS PASSED ✅  (§19 DefaultMetricsRecorder captured 43 metric names/125 series; real catalog + Flink wiring)
slatedb-jna-j11    → JNA BINDING PASSED ✅  (§17 FALLBACK-ONLY — for platforms hard-pinned to JDK 11/17; not needed if you can run JDK 22+)
```

Untested (need real infra/load): §8/§8.1 L0 write-stall backpressure, the throughput × checkpoint-interval matrix, and the per-cell TaskManager memory arithmetic (all derived from source, no cell run under load), §9/§9A memory-OOM/disk, §14 resharding (changing maxParallelism), §11 operational risks (S3 tail latency, cost, pre-1.0 format stability, failover fencing). Real rescale is verified both ways on MiniCluster (savepoint §16.18, retained checkpoint §16.19); only real-S3/multi-node scale remains.

`flink-slatedb-e2e` has multiple mains (swap the class name in the run command):
- `FlinkSlateDbE2E`: barrier-sentinel checkpoint + clone-restore.
- `FlinkSlateDbRecoveryE2E`: real `enableCheckpointing` + throttled replayable source + induced failure + recovery; asserts each key counted exactly 10.
- `SlateDbRescaleE2E`: §6.4 rescale merge (projection + scan-copy) across parallelism change; downscale 3 to 2 and upscale 2 to 4; asserts exact key-group partition.
- `FlinkHybridTieringE2E`: §13 hybrid — hot state in Flink `ValueState`, cold in SlateDB; demotion timers, promotion on cold-hit, hot-wins reads.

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
   `Db.flush()` (WAL enabled) is `FlushType::Wal` — WAL only, not memtable->L0. A checkpoint pins the manifest, which advances only on a **memtable** flush. So `flush()` + `createDetachedCheckpoint()` pins a manifest without the just-written data. **Fix:** `flushWithOptions(FlushType.MEM_TABLE)` before checkpointing. Without this, every restore silently loses state.

2. **§0: Flink 1.20 AND 2.3 both run on JDK 25.** The Java-version conflict (SlateDB needs 22+ FFM; Flink supports ≤17/21) is real but surmountable: `--add-opens` / `--enable-native-access` works on MiniCluster. Officially unsupported; validate under real load.

3. **§12.8 confirmed.** Clone-from-checkpoint excludes post-checkpoint writes and retains pre-checkpoint data. Exactly-once via clone-on-restore is sound (given #1's memtable flush).

4. **§5 API corrections** (confirmed via `javap`):
   - `CloneSourceSpec` is a plain data class, not a `withCheckpoint(...)` factory.
   - `CheckpointCreateResult.id()` returns **String** (not UUID); `.manifestId()` is a `long`.
   - Accessors are method-style; builders are non-chainable void setters; `AdminBuilder.build()` is sync.
5. **§7/§8: `Settings.set(key, valueJson)` takes JSON values.** Numbers bare (`"4096"`), durations as quoted strings (`"\"200ms\""`).
6. **`ObjectStore.resolve` requires an EMPTY path.** The store is the root; the DB path goes to the builder as the db-name.

The `§`-references throughout point into the **Design Doc** section below (this file is self-contained).

---
---

# Design Doc

> The full design document follows. The PoC above verifies its load-bearing claims. §16 records what was verified by running (including bugs that source-reading missed).



**Status:** Draft / design exploration
**Date:** 2026-07-11
**SlateDB version:** `0.14.1` (2026-07-01) + `io.slatedb:slatedb-uniffi` Java binding. All API signatures and defaults verified against shipped source, not RFC prose.
**Target Flink:** **both 1.20 (LTS) and 2.3**. They differ substantially; see **§0 Version matrix** first.

> **Contents:** **§0 version matrix (1.20 vs 2.3), read first.** §1-§12 core design. **§13 hybrid tiered state (RocksDB hot + SlateDB cold)**, the recommended adoption path. Inferred/unverified items called out in §12 and per-section.

---

## 0. Version Matrix: Flink 1.20 vs 2.3 (read first)

This design runs on **both Flink 1.20 (LTS) and 2.3**. Several code paths branch by version.

| Capability | Flink 1.20 | Flink 2.3 | Design impact |
|---|---|---|---|
| **Async state API** (`StateFuture`, async `ValueState`/`MapState`) | ❌ none; **synchronous only** | ✅ via `keyBy(...).enableAsyncState()`; descriptors under `org.apache.flink.api.common.state.v2`; `asyncValue()`/`asyncUpdate()`/`asyncGet()`… | On 2.3 the hot tier / non-blocking reads can use native async state; on 1.20 they cannot. |
| **ForSt / disaggregated backend** | ❌ does not exist | ✅ available; **recommended backend for async state** ("spill to remote FS when necessary") | The "just use ForSt" alternative is **real on 2.3**, **unavailable on 1.20**. |
| **State backends** | `HashMapStateBackend`, `EmbeddedRocksDBStateBackend` | + `ForStStateBackend` | Hot tier (§13): RocksDB on 1.20; RocksDB **or** ForSt on 2.3. |
| **`getMailboxExecutor()` on `RuntimeContext`** | ❌ absent | ❌ **also absent** | Neither version exposes it to `KeyedProcessFunction`. Non-blocking on 2.3: `enableAsyncState()`. On 1.20: custom operator (`AbstractStreamOperator` + `OneInputStreamOperator`). |
| **Parallelism getters** (`getNumberOfParallelSubtasks` etc.) | ✅ on `RuntimeContext` (deprecated since 1.19) **and** via `getTaskInfo()` | ❌ **removed** from `RuntimeContext`; **must** use `getTaskInfo()` | §3 code must use `getTaskInfo()` to compile on 2.3 (works on 1.20 too). |
| **`open()` signature** | `open(Configuration)` | `open(OpenContext)` | Branch per version, or target the common ancestor. |
| **`onTimer`/`processElement` synchronization** | ✅ guaranteed | ✅ guaranteed (verbatim, unchanged) | §13.4 consistency argument holds on both. |
| **JVM required to run SlateDB in-process** | Java 22+ (SlateDB FFM floor); 1.20 stock = Java 11/17 | Java 22+; 2.3 stock = Java 17/21 | ⚠️ Both Flink versions **run on JDK 25** (verified §16.3) with `--add-opens`. Officially unsupported; validate under load. |

**Portability:** code against `getTaskInfo()` (works on both). Isolate `open()` + `enableAsyncState()` behind a version shim. SlateDB-facing code (§5-§9) is version-independent; only Flink-API glue (§3, §6.2, §13.6) branches.

**"Offload RocksDB" alternatives:**
1. **Changelog State Backend** (`state.backend.changelog`): both versions, fully integrated. If the goal is faster checkpoints/recovery/rescale, **try this first.**
2. **ForSt**, **2.3 only.** If true disaggregated state is the goal, weigh ForSt (integrated, native async) before this DIY design.
3. **This DIY SlateDB design:** justified if you need SlateDB's engine specifically, run on 1.20 (no ForSt), or need one design across both versions (ForSt is 2.3-only).

### 0.1 Decision guide: pick the path by goal and version

Answer top-to-bottom; first match wins.

| # | If your situation is… | On Flink 1.20 | On Flink 2.3 |
|---|---|---|---|
| 1 | Pain is **slow checkpoints / recovery / rescale**, not "local disk exists" | **Changelog backend** (config flag) | **Changelog backend** |
| 2 | Want **true disaggregated state**, willing to use an integrated backend | Not available; use Changelog, upgrade to 2.3, or take path 4 | **ForSt** via `enableAsyncState()` (the intended answer) |
| 3 | Need **exactly-once keyed state**, only want to **bound RocksDB size** (mirror writes OK) | **Hybrid Pattern 1** (§13.2, write-through; SlateDB authoritative) | Pattern 1, **or** ForSt if disaggregation is acceptable |
| 4 | Need SlateDB's **object-store-native engine specifically**, cold tail **rarely read** | **Hybrid Pattern 2** (§13), blocking cold reads, `KeyedProcessFunction` | Same, but first ask if **ForSt** suffices (usually yes) |
| 5 | Need SlateDB engine, cold tail **frequently read** (needs non-blocking) | **Custom operator** + mailbox (§13.6), significant effort | **ForSt** via `enableAsyncState()`; don't hand-roll SlateDB here |
| 6 | Need **one design that runs uniformly on both versions** | DIY SlateDB (§5–§13) is the only cross-version-uniform option (ForSt is 2.3-only) | " |

**Heuristics:**
- Try Changelog first. Config change, both versions, solves the most common pain.
- On 2.3, ForSt almost always beats DIY SlateDB. The DIY path earns its keep on 1.20 (no ForSt) or with a hard SlateDB engine requirement.
- Non-blocking cold reads flip toward ForSt (2.3) or custom operator (1.20): `KeyedProcessFunction` cannot do non-blocking state on either version.
- Cross-version uniformity is the DIY design's one clear structural win.

---

## 1. Purpose & Scope

Design for using **SlateDB** (an LSM key-value store built on object storage) as the **keyed-state store inside a Flink `KeyedProcessFunction`**, operated outside Flink's managed keyed-state backend.

This means re-implementing by hand: key-group partitioning, checkpoint-barrier coordination, rescaling, and native-memory accounting. Almost every hard part here is something Flink's integrated backends (RocksDB, ForSt) already solve. Choosing SlateDB-in-a-ProcessFunction means owning that work in exchange for disaggregated-storage properties.

---

## 2. Motivation

### Why disaggregated state at all
Local RocksDB state is the operational pain in Flink: checkpointing, rescaling, and recovery all suffer because state is pinned to local disk. Disaggregated storage (S3/GCS, addressable by any node) targets this directly.

### Why not ForSt (Flink's native disaggregated backend)
ForSt is the integrated answer and should be the default consideration. The critiques:
- ForSt's performance depends on the Flink 2.0 async state model (`StateFuture`). Only async-rewritten operators benefit; the synchronous ecosystem is left behind.
- ForSt is a RocksDB fork retrofitted onto remote storage, whose access pattern (many small random ops) is the opposite of what object storage rewards. SlateDB was designed around the object-store cost model.
- ForSt still leans on local disk as a working-set cache; cold reads fall off a latency cliff.
- It's a C++ RocksDB fork to maintain forever.

**Counterpoint:** ForSt is natively integrated with the checkpoint coordinator, rescaling, and timer system. SlateDB is not. This doc is the price of that gap. **Re-evaluate ForSt before committing.**

### 2.1 Architecture at a glance

SlateDB is an LSM key-value store whose **durable state lives entirely in object storage**; the process holds only volatile state (memtables + caches).

```
┌────────────────────────────────────────────────────────────────────────────────────┐
│  PROCESS  (e.g. Flink TaskManager JVM)                                             │
│                                                                                    │
│  Java/Kotlin app ──FFM (§17) or JNA──▶ SlateDB binding                             │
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

**Reading it:**
- Write path: WAL buffer (durability) -> memtable. Full memtable freezes; flusher writes it as an L0 SST.
- Read path: newest to oldest (memtable -> imm memtables -> L0 -> sorted runs), first hit wins; bloom filters (§5B) skip SSTs that can't hold the key.
- The disaggregation line is the process boundary. Everything durable is in object storage; in-process is volatile memtables + caches (off-heap, §9 OOM risk). Local disk untouched unless disk cache enabled.
- Compaction is not deletion. Compactor rewrites manifest and orphans old SSTs; GC reclaims after 900s checkpoint expiry (§16.13).
- Single-writer via CAS + epoch fencing on manifest -> **one DB per subtask** (§4).

---

## 3. Background: Flink Keyed State & Rescaling Model

We replicate this model on top of SlateDB.

- **Key groups** partition the key space; count = `maxParallelism` (set at job start, immutable).
  `keyGroup = murmurHash(key.hashCode()) % maxParallelism`
- Each subtask owns **one contiguous `KeyGroupRange`** (e.g. `[0,341]`).
- Rescaling reassigns key-group ranges. A new subtask's range may span parts of several old instances.

### `KeyGroupRange` is NOT exposed to ProcessFunction, so reconstruct it
`KeyGroupRange` is in `org.apache.flink.runtime.state`, kept out of the DataStream API. Reconstruct from `RuntimeContext`:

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

> ⚠️ `KeyGroupRangeAssignment` is runtime-internal (`flink-runtime`), no `@Public` guarantee. `open(Configuration)` on 1.20 vs `open(OpenContext)` on 2.3. Direct `RuntimeContext` parallelism getters are removed on 2.3; use `getTaskInfo()` to compile on both.

---

## 4. Physical Layout Decision (the most important architectural choice)

Three ways to map SlateDB instances to Flink subtasks:

| Layout | Rescale cost | Per-subtask steady-state overhead | Trade-off |
|---|---|---|---|
| **Shard-per-bucket** (fixed N shards, each = contiguous bucket of key groups, one SlateDB per shard) | **~zero byte movement** (pure ownership reassignment) | **∝ N/P instances per subtask** (see §4.1) | Zero-copy rescale; a shard is never split across subtasks; **but per-subtask cost multiplies by N/P**, not "fixed and small" |
| **One-DB-per-subtask** (RocksDB-style) | near-zero for base (clone), scan-copy for the rest | **exactly 1 instance per subtask; lowest** | Fewest instances -> lowest steady-state overhead; pays at rescale (scan-copy on downscale); hand-rolled merge loop |
| **One shared DB** (prefix by key group) | ~zero | — | ❌ **Infeasible**: SlateDB is single-writer (manifest epoch fencing); can't have all subtasks writing one DB |

### 4.1 Per-subtask instance count is N/P

Shard-per-bucket gives a fixed number of DBs total (N); **per subtask you run `N/P` instances**. Since N must be >= max intended parallelism, low P makes N/P large: **N=512, P=8 -> 64 instances per subtask.**

**Shared vs. per-instance across N/P instances:**

| Resource | Shared? | Consequence |
|---|---|---|
| **Tokio runtime** | ✅ **process-wide** (`static OnceLock<Runtime>`, tune via `SLATEDB_UNIFFI_RUNTIME_THREADS`) | No thread explosion from many instances. But competes with Flink task threads for CPU. |
| **Block/meta cache (`DbCache`)** | ✅ **shareable & collision-safe**: `Arc<dyn DbCache>`; build one, pass to every `withDbCache(...)` | Collapses §9 cache multiplier to a single shared pool. Keys per-DB scoped via `CachedKey.scope_id` (§12.7). |
| **Object-store disk cache** | ✅ shareable via same `root_folder` | §9A disk multiplier collapses too. |
| **`max_unflushed_bytes` buffers** | ❌ **per-instance** | Dominant memory cost: **N/P × 1 GiB default**. Cut to 384 MiB (§8.1; not lower unless `l0_sst_size_bytes` drops too). |
| **Active memtable + in-flight L0 encodes** | ❌ **per-instance** | ~344 MiB per DB that `max_unflushed_bytes` does not count (§8.1, §9.1). |
| **Embedded compactor** | ❌ **per-instance** | N/P compactors per subtask, each polling manifest every 5s -> **N GETs / 5s across the job**. Offload to sidecar. |
| **Object-store connections** | ❌ per-instance | N/P × connection pools. |

**Flink performance impact** (linear in N/P, tunable):
1. **CPU:** N/P compactors compete with task threads. Bound via `SLATEDB_UNIFFI_RUNTIME_THREADS` + `max_concurrent_compactions`.
2. **S3 requests:** N manifest polls / 5s + N compactors' GET/PUT — scales with N, not P.
3. **Memory:** N/P × `max_unflushed_bytes` (cache mitigated by sharing).

### 4.2 Recommendation: pick by where you want to pay

The trade is **steady-state overhead (proportional to N/P) vs. rescale cost**:

- Shard-per-bucket with N close to typical P (N/P in low single digits) gives zero-copy rescale and low overhead. That is the sweet spot; do not set N enormous "to be safe."
- With N >> P the rescale win is real, but per-subtask overhead (N/P x unflushed + N/P compactors) is significant. Only worth it if rescales are frequent and you apply all mitigations.
- One-DB-per-subtask has the lowest steady-state overhead (exactly 1 instance), pays at rescale via scan-copy. If rescales are rare and N/P would be large, this is the better choice.

**Mitigations for many-shard:** (1) share one `DbCache` across shards (collision-safe, §12.7); (2) cap `SLATEDB_UNIFFI_RUNTIME_THREADS`; (3) cut `max_unflushed_bytes` to 384 MiB (§8.1); (4) offload compaction to sidecar (§7.1a).

---

## 5. Verified SlateDB API Surface

### 5.1 Java binding basics
- Maven: `io.slatedb:slatedb-uniffi`; package `io.slatedb.uniffi`.
- UniFFI-generated; async Rust methods surface as **`CompletableFuture`** in Java. No JNI.
- Handles are `AutoCloseable` (try-with-resources for native destructor).

### 5.2 `Db` methods (all async, returning `CompletableFuture`, unless noted)

| Java method | Returns | Notes |
|---|---|---|
| `get(byte[])` | `CompletableFuture<byte[]>` | **null if absent** |
| `put(byte[],byte[])` | `CompletableFuture<WriteHandle>` | **not `Void`** |
| `delete(byte[])` | `CompletableFuture<WriteHandle>` | single-key only |
| `merge(byte[],byte[])` | `CompletableFuture<WriteHandle>` | ✅ merge operator, race-free associative RMW |
| `write(WriteBatch)` | `CompletableFuture<WriteHandle>` | batch |
| `scan(KeyRange)` | `CompletableFuture<DbIterator>` | takes a `KeyRange` object |
| `scanPrefix(byte[],KeyRange)` | `CompletableFuture<DbIterator>` | prefix + sub-range |
| `flush()` | `CompletableFuture<Void>` | |
| `begin(IsolationLevel)` | `CompletableFuture<DbTransaction>` | ✅ transactions (SSI) |
| `snapshot()` | `CompletableFuture<DbSnapshot>` | |
| `shutdown()` | `CompletableFuture<Void>` | **the graceful close** (`close` is reserved for the AutoCloseable destructor) |
| `status()` | `DbStatus` | **synchronous** (only non-async method) |

### 5.3 Checkpoint & clone live on `Admin`, not on `Db`

- **Checkpoint:** `admin.createDetachedCheckpoint(CheckpointOptions)` -> `CompletableFuture<CheckpointCreateResult>`. "Detached" = outlives the `Db` handle. Also on `Admin`: `listCheckpoints`, `deleteCheckpoint`, `refreshCheckpoint`, `runGcOnce`.
- **Clone** (shallow, shares SSTs):
  ```java
  CloneSourceSpec src = CloneSourceSpec.withCheckpoint(parentPath, cpId); // cpId is a String
  CloneBuilder cb = admin.createCloneBuilderFromSource(src);   // SYNC
  cb.withClonePath(newPath);        // setters return void (NOT chainable)
  cb.withObjectStore(store);
  await(cb.build());                // async → CompletableFuture<Void>
  ```
  Clone is a **shallow copy**: new manifest references the same SSTs. The clone reads parent's SSTs and pins them via the checkpoint, so GC must be reference-aware; repeated clones build a chain (§6.5).

### 5.4 Builders are NOT fluent
Setters return `void` (throw on error), not `this`. Call each as a separate statement.

| Builder | Constructor | `build()` |
|---|---|---|
| `DbBuilder` | `new(path, store)` sync | **async** -> `CompletableFuture<Db>` |
| `AdminBuilder` | `new(path, store)` sync | **sync** -> `Admin` (no future!) |
| `DbReaderBuilder` | sync | async |
| `CloneBuilder` | **no public ctor**, only via `admin.createCloneBuilderFromSource(spec)` | async -> `Void` |

`DbBuilder` methods: `withSettings(Settings)`, `withWalObjectStore`, `withDbCache(DbCache)`, `withDbCacheDisabled()`, `withMergeOperator`, `withFilterPolicies`, `withSstBlockSize`, `withSegmentExtractor`, `withMetricsRecorder`, `withSeed`.

### 5.5 ❌ What does NOT exist
- **Range delete:** absent in 0.14.1. Logical clipping on rescale is mandatory (§6.4).
- `Db.create_checkpoint`: Rust-only, not exported in binding; use `Admin.createDetachedCheckpoint`.
- `with_compaction_runtime`: Rust-only, not on Java `DbBuilder`.
- `CheckpointScope` enum: Rust-only, not needed in Java.

### 5A. Supporting types (all present in the binding)

| Type | uniffi kind | Java usage | Verified |
|---|---|---|---|
| `WriteBatch` | Object | `new()`, `put/delete/merge(+WithOptions)`; **single-use once submitted** | `write_batch.rs` |
| `DbIterator` | Object | `next()` -> `CompletableFuture<KeyValue>` (**null = end**), `seek()`, both async | `iterator.rs` |
| `KeyValue` | Record | `.key` (`byte[]`), `.value` (`byte[]`), **`.seq`, `.createTs`, `.expireTs`** | `types.rs` |
| `DbReader` + `DbReaderBuilder` | Object | `new(path, store)` sync; `withCheckpointId(String)`; `build()` async -> `DbReader`; read-only `get`/`scan` families | `builder.rs`, `db_reader.rs` |
| `CheckpointOptions` | Record | fields `lifetimeMs`, `source`, `name` (all nullable) | `config.rs` |
| `CheckpointCreateResult` | Record | **`.id` is a `String`** (not `UUID`), `.manifestId` (`long`) | `types.rs` |
| `KeyRange` | Record | `start`/`end` (`byte[]` bounds) + inclusivity flags (§14.5) | `types.rs` |
| `CloneSourceSpec` | ⚠️ used by `createCloneBuilderFromSource`; exact Java shape not yet captured (§12.1) | | `types.rs` |

Checkpoint ids are `String` end-to-end in Java. Rust uses `Uuid` internally and parses at the boundary. Anywhere this doc wrote `UUID cpId`, the Java type is `String`.

Rescale-read path confirmed viable. `DbReaderBuilder.withCheckpointId(cpId)` + `DbReader.scan(range)` + `DbIterator.next()` drive the §6.4 merge loop.

### 5B. Bloom filters (default-on, tunable, exposed in Java)

Per-SST bloom filters, same purpose as RocksDB's: skip an SST's data blocks (and on object storage, a whole S3 GET) when the key is definitely absent.

| Aspect | Value | Note |
|---|---|---|
| Default | **ON** | SST gets a filter when **>= `min_filter_keys` = 1000** keys. Smaller SSTs skip it. |
| Sizing | **10 bits/key** default | Comparable to RocksDB. Memory in **128 MiB meta cache** (§9), off-heap. |
| Java control | `DbBuilder.withFilterPolicies(List<FilterPolicy>)` | Tune bits/key or disable. Reader must match writer's `min_filter_keys`. |
| Prefix filters | `PrefixExtractor` (bound) | Prefix-bloom mode; useful with key-group byte prefix (§6.1) for `scan_prefix`. |

**Why it matters more here than in RocksDB:** a RocksDB filter saves a local disk read (us); a SlateDB filter saves an **object-store round-trip** (ms + request cost). SlateDB caches filters in the meta cache (§9), functionally equivalent to RocksDB's pinned filter blocks.

### 5C. On-disk file formats

What SlateDB writes to object storage (SST format v2, manifest format v2). Useful for debugging, sizing (§9A), or reasoning about checkpoint/clone (§6.6).

**Five file kinds, all write-once (immutable + CAS-ordered):**

```
<db-root>/
├── wal/          00000000000000000001.sst   ← WAL SSTs             (zero-padded u64 id)
├── compacted/    01J79C21YKR31J2BS1EFXJZ7MR.sst  ← L0 + sorted-run SSTs (ULID id)
├── manifest/     00000000000000000002.manifest   ← LSM state snapshots  (zero-padded u64; highest id = current)
├── compactions/  00000000000000000005.compactions ← compactor job state (zero-padded u64)
└── gc/           manifest.boundary  compactions.boundary  ← GC low-water marks (bare integer)
```

#### SST files (`wal/*.sst` and `compacted/*.sst`)

Same binary format for both; `sst_type` (Wal vs Compacted) distinguishes them. An SST is sorted **data blocks** + a **footer**:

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

Data block (V2, prefix-compressed): restart points every 16 entries store a full key (binary search); entries between delta-encode against previous key.

Per-row layout (MVCC, with tombstones and TTL):

```
┌────────┬──────────┬───────────┬────────────┬───────┬──────┬───────┬────────────┬────────────┐
│ shared │ unshared │ value_len │ key_suffix │ value │ seq  │ flags │ [expire_ts]│ [create_ts]│
│ varint │ varint   │ varint    │ var        │ var   │ u64  │ u8    │ i64        │ i64        │
└────────┴──────────┴───────────┴────────────┴───────┴──────┴───────┴────────────┴────────────┘
  shared = bytes in common w/ previous key (0 at a restart point)
  value  = OMITTED for tombstones (value_len=0)
  seq    = MVCC sequence number      flags = TOMBSTONE 0x1 | HAS_EXPIRE_TS 0x2 | HAS_CREATE_TS 0x4 | MERGE_OPERAND
```

This is why `KeyValue` exposes `.seq()`, `.createTs()`, `.expireTs()`, straight off the wire. WAL SSTs are identical except `sst_type=Wal` and `first_entry` is a sequence number, not a key.

#### Manifest (`manifest/<u64>.manifest`), the root of truth

The LSM tree lives here, not in the SSTs. A new manifest is written on every state change via CAS; highest id = current state.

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

`writer_epoch`/`compactor_epoch` are the fencing tokens behind the single-writer invariant.

#### Compactions (`compactions/<u64>.compactions`), the compactor's work state

Separate from manifest so tracking in-flight jobs doesn't churn it.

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

Single monotonic integer: the id below which manifest/compactions files have been GC'd. Don't exist on a fresh DB until the first GC pass.

**Unifying pattern:** every file is write-once, content-addressed by a monotonic/ULID id; state advances by writing a new file and CAS-ing the manifest. That immutability is the substrate checkpoint (§6.6), clone-restore (§16.6), and GC (§16.13) build on.

### 5D. Size limits: how big can one instance get?

No explicit total-size limit. No `MAX_DB_SIZE`, no SST count cap. Capacity is bounded by object-store capacity plus a few wire-format limits on individual items.

**Hard limits (wire format):**

| Item | Max | Source |
|---|---|---|
| **Key size** | **65,535 bytes** (`u16`), and non-empty | binding `db.rs` |
| **Value size** | **~4 GiB** (`u32::MAX`) | binding `db.rs` |
| **Single data block** | **64 KiB** | block-internal restart offsets are `u16` (`block_v2.rs`), why `SstBlockSize` (§5C) maxes at 64 KiB |
| **Items per collection crossing FFI** | `i32::MAX` (~2.1 B) | UniFFI `Vec` length is `i32`, a per-*call* cap, not a DB cap |

**Unbounded by the format:** total DB size, key count, SST count. An instance scales to terabytes-petabytes, whatever the bucket holds.

The practical ceiling is the MANIFEST. It lists every live SST, is read on open, and rewritten whole on every state change via CAS. Millions of SSTs make a large manifest; **compaction keeps this in check** by merging small SSTs into fewer sorted runs. "How big can it get" is really "can compaction keep up with your write rate."

**Per-file sizing defaults (tunable):** `l0_sst_size_bytes` 64 MiB, `max_sst_size` **256 MiB** (`config.rs:1268`; the 1 GiB figure that used to sit here comes from a doc-comment example at `config.rs:64`, not from `Default`), `max_unflushed_bytes` 1 GiB.

**For Flink keyed state:** per-key values < 4 GiB and keys < 64 KiB are trivially satisfied. Per-subtask DB size is gated by S3 quota and compaction health. §8.1 turns "can compaction keep up" into per-shard numbers. ⚠️ Not load-tested at multi-TB / millions-of-SSTs scale (§11).

---

### 5E. WAL design & recovery

The WAL provides **durability**: crash-safe writes before the larger memtable-to-L0 flush. A log-ordered buffer is flushed as SST-format files to object storage, then replayed from a manifest watermark on recovery, de-duped by sequence number.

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
│     → can live on a SEPARATE fast store (withWalObjectStore, §18.8: S3 Express)      │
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
│    missing WAL SST mid-replay + writer_epoch bumped → Fenced (§18.9 zombie writer)   │
└──────────────────────────────────────────────────────────────────────────────────────┘

  Optional: wal_enabled=false → writes skip the WAL, durable only at L0 flush. Faster;
  loses sub-flush durability. Valid for Flink (barrier memtable-flush is the true point).
```

For Flink, leave the WAL off. `wal_enabled=false` is the better default, because Flink's exactly-once doesn't need per-write durability. The true durability point is the memtable flush at the checkpoint barrier (§6.3/§16.2). Writes lost before that barrier are re-generated by Flink source replay (§18.7). The WAL is redundant with Flink's replay and costs ~1ms/write group-commit latency plus extra S3 writes.

**Keep WAL ON only if** you read from SlateDB between checkpoints and can't tolerate re-processing, or you use CDC/`WalReader` (§18.10). If on, use `withWalObjectStore` for a low-latency store (§18.8).

⚠️ Either way, the checkpoint still needs `flushWithOptions(MemTable)` (§16.2). That's a memtable flush, unrelated to `wal_enabled`.

---

## 6. Detailed Design: Keyed State Integration

### 6.1 Key encoding
SlateDB has **no column families** (unlike RocksDB), so multiplex all states into one keyspace. **Key group must be the leading bytes** so sorted-order range ops work:

```
[ keyGroup (1–2 bytes) ][ stateId ][ serialized key ][ namespace ]
   ^ leading, enables       ^ which ValueState/MapState/…
     contiguous key-group
     scans
```
`keyGroupPrefixBytes` = 1 if `maxParallelism <= 128`, else 2 (mirror Flink). Sorted LSM order means a *range* of key groups is one contiguous byte range, the same trick Flink plays for rescale.

### 6.1a Value serialization: reuse Flink's `TypeSerializer` (✅ verified, `FlinkSerdeSlateDbE2E`)

SlateDB stores `byte[]`, no type info, like RocksDB. Serialize the same way Flink's RocksDB backend does: `TypeSerializer<T>` from `TypeInformation`, encode via `DataOutputSerializer` / `DataInputDeserializer`. Don't hand-roll.

```java
TypeSerializer<T> ser = TypeInformation.of(MyPojo.class).createSerializer(execConfig);
// reuse buffers per operator (single-threaded per subtask) — no per-call alloc
DataOutputSerializer out = new DataOutputSerializer(64);
DataInputDeserializer in  = new DataInputDeserializer();
byte[] toBytes(T v)  { out.clear(); ser.serialize(v, out); return out.getCopyOfBuffer(); }  // → db.put
T fromBytes(byte[] b){ in.setBuffer(b, 0, b.length); return ser.deserialize(in); }           // ← db.get
```

Verified by `FlinkSerdeSlateDbE2E` (1000-key POJO round-trip including RMW). Caveats:
- Use POJOs with no-arg ctor, not Java `record`s (Kryo can't serialize records on JDK 16+).
- Use mutable collections (`ArrayList`, not `List.of(...)`) for collection fields.
- Schema evolution is NOT free. SlateDB isn't wired to `TypeSerializerSnapshot`; version your own schema. Part of the §15 integration cost.
- Flink serializers aren't byte-order-preserving. Fine for `get`/`put`; a caveat for `scan` ordering by value.

Deserialization on hot reads. Block cache (§9) caches SST blocks (bytes), not Java objects, so every `get` pays FFI copy + deserialize on a cache hit. That's a few us (§16.14); the block cache already removes the expensive part (1-10 ms S3 read). **SlateDB's block cache is the right default.** Only add a bounded on-heap object cache if profiling shows deserialize is a real hotspot. If you do, shrink the block cache (§9.1a) to avoid double-caching.

### 6.2 Write/read path & the sync/async boundary
The boundary: **`CompletableFuture` vs. Flink's single-threaded-per-subtask model.** Two shapes:

| Operator does… | Use | Why |
|---|---|---|
| RMW keyed aggregation, timers, per-key correctness | **`KeyedProcessFunction`** (blocking) | single-threaded per key, so no races |
| Pure lookup / enrichment / **idempotent or associative** writes | **`RichAsyncFunction` + `AsyncDataStream`** | non-blocking, high throughput |

**Blocking `KeyedProcessFunction` (matches "SlateDB IS my keyed state"):**
```java
byte[] cur = await(db.get(k));    // BLOCKS ms-scale remote read
byte[] nxt = update(cur, e);
await(db.put(k, nxt));            // safe: single-threaded per key
```
RMW here is correct because Flink processes one element at a time per subtask. The cost is throughput. Mitigate with an in-memory write-back cache for the hot set, `WriteBatch` coalescing, and flush-at-barrier.

**Read-your-writes is guaranteed within the instance** (⚡ verified, §16.15). Writes land in the mutable memtable synchronously; reads go newest-to-oldest, so unflushed writes are found first. **Visibility is independent of durability**: even `await_durable=false` writes are immediately readable by the same instance. The write-back cache is a throughput optimization, not a correctness requirement.

**`RichAsyncFunction`** keeps N requests in flight for throughput, **but two in-flight updates to the same key can interleave, and there are no timers / no Flink keyed state inside it.**
- ✅ read-through lookups, idempotent/blind writes.
- ❌ **unsafe for RMW** unless the write is associative; use **`db.merge`** (below), which sidesteps the race entirely.

**Third path (correctness + non-blocking):** fire `db.get()`, schedule continuation on `MailboxExecutor`, drain before `snapshotState`. ⚠️ On 1.20 this requires a **custom operator** (`AbstractStreamOperator` + `OneInputStreamOperator`); `KeyedProcessFunction` has no `getMailboxExecutor()` (§0).

**Race-free RMW:** `db.merge(k, operand)` for associative aggregations, or `db.begin(IsolationLevel)` transactions. `merge` makes `RichAsyncFunction` viable for counters, sums, set-union.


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
- Store the handle triple `(dbPath, slateCheckpointId, keyGroupRange)`. **This is your equivalent of Flink's `KeyedStateHandle`**.
- Use **union operator list state**, not keyed state: on restore every new subtask gets the *full* list of old handles and self-selects the ones it must pull from.
- **DB naming:** name by a stable identity (`s3://bucket/<jobId>/<operatorUid>/<uuid>/`), **NOT by `subtaskIndex`** (reassigned on rescale).

### 6.4 Rescale (one-DB-per-subtask case)

Rescale happens **only at savepoint/checkpoint restore**. Each subtask's handle rides in Flink **union list state**; on restore every subtask receives the full list and rebuilds from old shards intersecting its new key-group range (upscale = projection, downscale = union). Verified by §16.18:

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
   • ranges contiguous+adjacent by construction (big-endian kg prefix, §18.3) → union legal
   • cpId rides in the SAME Flink checkpoint as the data → restore aligns state to that point
   • upscale = split one shard (projection); downscale = merge many (union)
```

The manual scan-copy fallback below predates projection/union (§16.17); **prefer the projection/union approach above.** Scan-copy version:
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
**Clipping without range-delete:**
- Logical clip = do nothing. Reads/writes are scoped to owned key groups; dragged-in groups are never addressed. Mandatory (no `deleteRange` exists).
- Physical reclaim: `withProjectionRange` on clone, background scan-and-tombstone, or let it ride until next rebuild.

Key property: each key group owned by exactly one old subtask. **No merge conflicts.** Upscale is cheap (clone + sliver copy). Downscale is where byte movement shows up.

Better: RFC-0004 projection + union (✅ verified, §16.17). Both reachable from Java via `CloneBuilder`:
- **Split (upscale) = projection:** `cb.withProjectionRange(range)` clones restricted to a key range. Near-zero copy.
- **Merge (downscale) = union:** `cb.withSource(spec)` per source; `build()` unions non-overlapping shards, no scan-copy.
```java
// downscale: union the ranges this subtask now owns (one withSource per old shard)
CloneBuilder cb = admin.createCloneBuilderFromSource(
        new CloneSourceSpec(shardA, null, keyRangeFor(rangeA)));   // 1st source + its range
cb.withSource(new CloneSourceSpec(shardB, null, keyRangeFor(rangeB)));  // APPENDS 2nd source
cb.withClonePath(myNewPath);
await(cb.build());   // myNewPath = union(A,B), referencing both shards' SSTs
```
**Union rules (enforced):** sources must be **non-overlapping AND adjacent**, and each source's **WAL must be flushed to L0** first. Key-group prefixing (§6.1) makes ranges naturally non-overlapping/adjacent. ⚠️ You must track which range each DB owns (SlateDB doesn't remember).

### 6.5 Clone lifecycle caveat (GC)
Clones are **not self-contained**: they read the parent's SSTs at the parent path and pin them via the checkpoint. Therefore:
- Old pre-rescale DBs **cannot be blindly deleted** while any clone references their SSTs, so **GC must be checkpoint-reference-aware**.
- Repeated rescales build **chains of clones**, so run periodic full compaction/rewrite to collapse the chain, else read amplification and cross-path fan-out grow.
- Configure via `garbage_collector_options`; `Admin.runGcOnce` is the manual trigger.

### 6.6 Exactly-once semantics: the trap

SlateDB writes to S3 are durable independently of Flink checkpoints. After restore, the DB contains post-barrier writes. **How you reopen decides whether exactly-once holds:**

| Open mode | Post-checkpoint writes | Verified in | Safe as authoritative state? |
|---|---|---|---|
| **Checkpoint-pinned READER** (`DbReaderBuilder.withCheckpointId`) | ✅ **excluded**: WAL replay bounded by manifest `next_wal_sst_id` | `db_reader.rs` | ✅ clean point-in-time snapshot |
| **Normal WRITER reopen** (`DbBuilder.build` on existing DB) | ❌ **RESURRECTED**: `WriterFencer::fence` scans object storage, replays all post-barrier WAL into new L0 | `fence.rs` | ❌ **violates exactly-once** |

**Consequence:** on `initializeState` you **must NOT** plain-reopen the writer. Clone from the pinned checkpoint (`CloneSourceSpec.withCheckpoint`), giving a fresh writable DB rooted at the checkpoint's manifest with no post-checkpoint WAL. **Clone-on-restore is the mechanism that makes exactly-once possible.** A direct writer reopen is unsafe.

Alternative: **idempotent/`merge`-only writes** that are replay-safe.

> ✅ **Verified (§12.8):** `clone.rs` bounds WAL copy to `[replay_after_wal_id+1, next_wal_sst_id)`, so post-checkpoint WAL is not carried over. Sound for single-source case.

---

## 7. Compaction Strategy

SlateDB's compactor runs **embedded in the writer process by default** (inside the TM JVM, on Tokio threads).

### 7.1 Deployment options

A compactor is really two roles, and 0.14.1 lets you place them separately. The **coordinator** reads the manifest, decides what to compact, and commits results. The **worker** does the actual merging: read input SSTs, write output SSTs. `CompactorOptions.worker` is `Some(...)` by default (`config.rs:1157`), so one embedded process plays both.

| | Embedded (default) | Coordinator embedded, workers out | Both out |
|---|---|---|---|
| Setup | none | `compactor_options.worker = null` + `slatedb run-worker` processes | `compactor_options = null` + `run-compactor --no-embedded-worker` + `run-worker` |
| CPU/IO on TM | **competes with stream work × N/P instances** | manifest polls only | none |
| Shipped in 0.14.1? | ✅ | ✅ | ✅ |
| Best when | ≤10 MB/s total (§8.1) | you want scheduling local, merging elsewhere | ≥100 MB/s, or many shards |

- **Disable the worker only:** `settings.set("compactor_options.worker", "null")`. Gated at `db/builder.rs:689`. ⚠️ Omitting `worker` from JSON does **not** disable it: the field carries `#[serde(default = "default_compaction_worker_options")]`, which returns `Some(...)` precisely so a partial config cannot silently kill compaction (`config.rs:1279-1287`).
- **Disable both:** `settings.set("compactor_options", "null")`. Gated at `db/builder.rs:633-638`.
- Consider `garbage_collector_options` at the same time. It is also `Some` by default (`config.rs:993`) and also runs on TM threads, on a 60 s interval with a 300 s min-age (`garbage_collector.rs:55-56`).
- `compactor_options` is **mutually exclusive** with `DbBuilder::with_compactor_builder`.
- **Single-writer invariant:** never two coordinators on one DB. See §7.1b for what happens if you try.

Distributed compaction (RFC-0025) **is shipped**, correcting the earlier "roadmap only" claim. The protocol is in `compactor_state.rs:246` (`Submitted -> Scheduled -> Running -> Compacted -> Completed`), the worker claim path in `compaction_worker.rs:331` (`poll_and_claim`, optimistic CAS on `.compactions`, then validate against a manifest read *after* the claim), and reclaim-on-heartbeat-timeout in `compactor.rs:734` (`reclaim_stale_workers`). The CLI exposes both halves (`slatedb-cli/src/args.rs:205,218`). Many workers against one DB is a supported configuration; many *coordinators* is not.

### 7.1a The standalone recipe, and the compression trap (⚡)

```bash
# coordinator: schedules and commits, executes nothing
slatedb --env-file .env --path s3://bucket/flink-state/<job>/op-<hash>/<subtask> \
        run-compactor --no-embedded-worker

# workers: execute claimed jobs. Run as many as you want.
slatedb --env-file .env --path s3://bucket/flink-state/<job>/op-<hash>/<subtask> run-worker
```

Object store comes from env vars (`admin.rs:736`): `CLOUD_PROVIDER`, `AWS_BUCKET`, `AWS_REGION`, credentials.

`run-compactor`'s embedded worker writes uncompressed SSTs. `CompactorBuilder::build` constructs its `SsTableFormat` with `..SsTableFormat::default()` and no compression field anywhere on the builder (`db/builder.rs:1216-1220`, fields at `:1037-1053`), so its worker gets `compression_codec: None` and `min_filter_keys: 0`. This backend writes Zstd (`SlateDbOptions.java:37`). Reads keep working, because each SST's footer names its own codec (§16.22), but every compacted level comes out ~10x larger than the L0 SSTs that fed it. `CompactionWorkerBuilder::build` does honor both settings (`db/builder.rs:1437-1438`), and `run-worker` is the only CLI path that reads them (`slatedb-cli/src/main.rs:404-425`), so `--no-embedded-worker` + `run-worker` is not a style preference. `run-compactor` hardcodes `CompactorOptions::default()` (`main.rs:73`) and ignores config files entirely.

The worker reads `Settings::load()`, whose figment chain is defaults -> `SlateDb.json` -> `.toml` -> `.yaml` -> `.yml` -> `SLATEDB_` env (`config.rs:951-960`). The `Env` provider has no `.split()`, so **env vars only reach top-level keys.** Nested worker options need a file in the process working directory:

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

`compression_codec` and `min_filter_keys` both carry a "Must match the writer's" note in their doc comments (`config.rs:1242-1252`). Take it literally.

### 7.1b Ordering matters: a second coordinator poisons the first DB handle

`init_compactor` bumps `compactor_epoch` in the manifest on startup (`manifest/store.rs:52-67`, CAS loop at `slatedb-txn-obj/src/lib.rs:290-328`). The older compactor's next manifest touch fails `check_epoch` with `Fenced` (`lib.rs:402-412`). That error does not stay local:

```
sidecar starts → compactor_epoch++ → embedded coordinator's next refresh returns Fenced
  → the handler's `handle()` returns Err → MessageDispatcher::run exits with it (dispatcher.rs:305-332)
  → TaskMonitor::run writes it into the shared DbStatusManager and cancels every token (dispatcher.rs:577-615)
  → check_closed() now fails (db.rs:599-607)
  → every subsequent get/put/flush on that DB throws, from 11 call sites in db.rs alone
```

One fenced background task takes the whole DB handle down, and with it the Flink subtask. So the order is: **deploy with the compactor disabled, restart the job, then start sidecars.** Never the reverse, never overlapping.

Two smaller operational notes. The coordinator pins a 900 s checkpoint before every manifest write (`compactor_state_protocols.rs:246-256`), so restarting sidecars in a loop leaves a trail of pinned checkpoints holding SSTs alive; this is the same hardcoded 15 minutes §16.13 measured. And the sidecar needs the DB path, which contains the Flink JobID (`SlateDbStateBackend.java:177`) and therefore changes on every job submission. Options, worst to best: hand-roll the path per deployment; run a supervisor that LISTs for `*/op-*/*/manifest/` and starts a coordinator per hit; or move to shard-per-bucket (§7.2) so paths stop moving.

### 7.2 Why shard-per-bucket helps compaction
One-DB-per-subtask means N compactors per TM *and* N shifting compactor targets on every rescale (paths change with clone UUIDs). Shard-per-bucket gives fixed, rescale-invariant DB paths, hence a fixed set of `run-compactor` targets and no re-orchestration.

Sharding does **not** reduce per-subtask compaction work. Per-subtask ingest is R/P whatever N is, so all N buys you is granularity: shorter individual compactions and more independent compaction streams, paid for with N manifests, N coordinators, and N × `max_unflushed_bytes`. §8.1 has the sizing.

### 7.3 Does compaction block writes?
Not directly. Compaction reads immutable SSTs and writes new ones; writes flow to WAL/memtable/new-L0 on a separate path. Writer and compactor coordinate via CAS + epoch fencing (retry on conflict, no mutual blocking). A standalone compactor can safely run against a live writer. Verified by SlateDB's `test_compactor_compacts_l0`.

**But writes DO block via L0 backpressure when compaction falls behind:**
```
compaction can't keep up → L0 SST count climbs → hits threshold → writes PAUSE
→ processElement blocks on db.put/merge → operator stalls → Flink backpressure
→ checkpoint slows / times out
```
This is the pipeline-wide failure mode. See §8 for the exact knobs.

Separately, `await_durable=true` (default) blocks each write until durable in S3 (ms-scale, group-committed per `flush_interval`=100ms). **You can run `await_durable=false` in an exactly-once design** (§18.7): the true durability point is the barrier memtable-flush; pre-barrier losses are re-generated by Flink source replay. `false` + barrier-flush is exactly-once and much faster. See also §18.8 (WAL-on-fast-store) and §18.9 (sustained WAL failure = fatal).

---

## 8. Write Backpressure & Tuning (verified defaults)

`Settings::default()`:

| Field | Default | Meaning / action |
|---|---|---|
| **`l0_max_ssts_per_key`** | **8** | ⚠️ **PRIMARY write-stall driver:** writes pause after 8 uncompacted L0 SSTs on a key. Raise (24–48) to survive bursts; cost = point-read amplification |
| `l0_max_ssts` | 8 | total L0 cap (manifest bookkeeping); indirectly stalls flushes |
| `max_unflushed_bytes` | **1 GiB** | memory backpressure; also the dominant memory consumer (§9); cut to **384 MiB** per DB, not lower — see §8.1 |
| `l0_sst_size_bytes` | 64 MiB | memtable freeze size |
| `max_wal_flushes_before_l0_flush` | 4096 | force-freeze after N WAL flushes |
| `l0_flush_parallelism` | 4 | parallel memtable->L0 flushers |
| `flush_interval` | 100 ms | WAL flush cadence to object store |

`CompactorOptions::default()`:

| Field | Default | Action |
|---|---|---|
| `poll_interval` | **5 s** | how often compactor checks manifest. Burst can fill 8 SSTs within one poll window -> up to 5s stall. Lower to ~1s to react faster (cost: N x manifest GETs) |
| `max_concurrent_compactions` | 4 | lower if embedded (stop N compactors saturating TM CPU) |
| `commit_compacted_interval` | 1 s | |
| `manifest_update_timeout` | 300 s | |
| `worker_heartbeat_timeout` | 30 s | reclaim stalled worker's job |

`l0_max_ssts_per_key` is the single most important knob. With the default 8 and `poll_interval=5s`, bursty ingest can stall writes for up to 5s.

**Deadlock-safety:** the default scheduler sets its L0 trigger below `l0_max_ssts` so compaction fires before backpressure. Maintain this if you replace the scheduler.

**Post-rescale spike:** after clone/union merge, L0 count can be temporarily exceeded. Expect transient backpressure until compaction drains.

Set via the dynamic JSON setter:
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

Everything below is derived from source, not measured. §11 still lists L0 backpressure as unverified under real load. Treat them as starting points with a metric to watch: `db.l0_stall_count{type="num_ssts_per_key"}` and `db.backpressure_count` (§19.1).

#### The two rates that drive every knob

L0 SSTs come from two independent triggers, and the second one is easy to miss. The size trigger is `l0_sst_size_bytes` (`batch_write.rs:329-330`). The other is the checkpoint barrier: `checkpoint()` calls `flushWithOptions(MEM_TABLE)` (`SlateDbResource.java:198`), which reaches `request_batch_writer_flush(true)` and freezes the active memtable unless it is byte-for-byte empty (`batch_write.rs:364-375`). So **`l0_sst_size_bytes` is a ceiling on SST size, never a floor.** Short checkpoint intervals produce small L0 SSTs and no setting prevents it.

```
p  =  r / l0_sst_size_bytes  +  1 / checkpoint_interval        (L0 SSTs per second per DB)
      \___ size trigger ___/     \___ barrier flush ___/
```

A third trigger, `max_wal_flushes_before_l0_flush` × `flush_interval` = 4096 × 100 ms ≈ 410 s, only matters below ~0.16 MB/s per DB.

The stall headroom is 4 SSTs, not 8. The size-tiered scheduler refuses to propose anything until it has `min_compaction_sources` = 4 L0 SSTs (`size_tiered_compaction.rs:372-378`, `clamp_min` returns `None` below the threshold). Writes stop at `l0_max_ssts` = 8 or `l0_max_ssts_per_key` = 8 (`memtable_flusher/tracker.rs:288,292`, and again per-segment at `:315,321`). The gap between fire and stall has to absorb the whole round trip:

```
l0_max_ssts  ≥  min_compaction_sources  +  p × L
L ≈ coordinator poll_interval + 1.5 × worker compactions_poll_interval + merge time
```

The 1.5 is because the worker ticker carries `.with_jitter(0.5, rand)` (`compaction_worker.rs:856-873`), which draws uniformly from `[0.5×, 1.5×]` the interval (`dispatcher.rs:158`). At stock settings (5 s + 5 s) L ≈ 12.5 s plus merge time, across four independent tickers.

#### Shard count N

Pick N so per-DB ingest lands in single-digit MB/s, then floor it at max intended parallelism, since a shard cannot be split across subtasks (§4.1).

| Total write rate | N | Per-DB rate | Per-shard state ceiling |
|---|---|---|---|
| 1 MB/s | max(4, P) | 0.25 MB/s | anything |
| 10 MB/s | max(8, P) | 1.25 MB/s | ~2.5 TB at stock `max_sst_size` |
| 100 MB/s | max(16, P) | 6.25 MB/s | raise `max_sst_size` to 1 GiB first, then ~10 TB |

⚡ **`max_sst_size` defaults to 256 MiB** (`config.rs:1268`), not the 1 GiB §5D claims. The 1 GiB figure appears only in a doc-comment example (`config.rs:64`). §5D corrected.

The shard ceiling is the manifest, per §5D: it names every live SST and is rewritten whole on every CAS, and every checkpoint is a CAS. At an estimated ~150 bytes per SST entry, 10,000 SSTs is a ~1.5 MB object rewritten once per barrier per DB. That product, SST count × barrier rate, is the real bound rather than total bytes. The per-entry number is an estimate; nobody has measured a manifest at millions of SSTs (§11).

#### The matrix

Per-DB figures use the N above and `l0_sst_size_bytes` at its 64 MiB default. "L0 SST size" is what the barrier actually produces, which is why most cells are far under 64 MiB.

| Write rate | Checkpoint interval | N | r/DB | L0 SST size | L0 SSTs/s/DB | Profile |
|---|---|---|---|---|---|---|
| **1 MB/s** | 1 s | 4 | 0.25 MB/s | 0.25 MB | 1.00 | **B** |
| | 10 s | 4 | 0.25 | 2.5 MB | 0.10 | **A** |
| | 1 min | 4 | 0.25 | 15 MB | 0.021 | **A** |
| | 10 min | 4 | 0.25 | 64 MiB | 0.005 | **A** |
| **10 MB/s** | 1 s | 8 | 1.25 MB/s | 1.25 MB | 1.02 | **B** |
| | 10 s | 8 | 1.25 | 12.5 MB | 0.12 | **C** |
| | 1 min | 8 | 1.25 | 64 MiB | 0.036 | **A** |
| | 10 min | 8 | 1.25 | 64 MiB | 0.021 | **A** |
| **100 MB/s** | 1 s | 16 | 6.25 MB/s | 6.25 MB | 1.09 | **B + D** ⚠️ |
| | 10 s | 16 | 6.25 | 62 MB | 0.19 | **C + D** |
| | 1 min | 16 | 6.25 | 64 MiB | 0.11 | **C + D** |
| | 10 min | 16 | 6.25 | 64 MiB | 0.095 | **C + D** |

Sizes are wire bytes. The freeze check runs on `estimate_encoded_size_compacted`, which explicitly does **not** model compression (`format/sst.rs:1020`), so with Zstd on, a "64 MiB" freeze produces a much smaller object. Zstd measured 10.24x on this workload (§16.22). Compression makes SSTs smaller than the trigger, never larger.

#### Profile A, stock

Eight of twelve cells need nothing past what `SlateDbResource.java:118-126` already does. Only memory is worth touching, and only when N/P > 1:

```java
settings.set("max_unflushed_bytes", "402653184");   // 384 MiB
```

⚠️ **Correction to §9.4's "cut to 64–128 MiB."** That advice is unsafe at default `l0_sst_size_bytes`. The flush pipeline wants `l0_flush_parallelism` (4) × `l0_sst_size_bytes` (64 MiB) = 256 MiB of unflushed data in flight. Set the cap to 128 MiB and the `db.rs:330-400` memory-backpressure loop fires before four flushes can be outstanding, so you lose flush parallelism and gain a stall with a 30 s wait timeout (`db.rs:355`). 384 MiB clears 256 MiB plus WAL slack. If you genuinely need 128 MiB, cut `l0_sst_size_bytes` to 16 MiB in the same breath.

#### Profile B, checkpoint interval ≤ 1 s

One forced L0 SST per second per DB, and each one is small. Widen L0 and make each compaction consume more of them:

```java
settings.set("l0_max_ssts", "24");
settings.set("l0_max_ssts_per_key", "24");
settings.set("compactor_options.poll_interval", "\"1s\"");
settings.set("compactor_options.scheduler_options.min_compaction_sources", "\"8\"");
settings.set("compactor_options.scheduler_options.max_compaction_sources", "\"16\"");
```

⚠️ `scheduler_options` is a `HashMap<String, String>` (`config.rs:1111`) parsed with `value.parse::<usize>()` (`config.rs:1318`), so those two values must arrive as **JSON strings** while the sibling numeric fields must not. A bad value logs a warning and silently keeps the default (`config.rs:1320-1325`); it does not fail the build.

At `poll_interval` 1 s, L drops to ~8.5 s, so 8 + 8.5 ≈ 17 fits inside 24. Leave `manifest_poll_interval` at its 1 s default: it is the writer's only escape from a stall, since `Db::refresh_manifest()` has no Java binding (§5.5).

#### Profile C, moderate L0 pressure

```java
settings.set("l0_max_ssts", "16");
settings.set("l0_max_ssts_per_key", "16");
settings.set("compactor_options.poll_interval", "\"2s\"");
```

#### Profile D, 100 MB/s with compaction out of the TaskManager

L0 count stops being the binding constraint here; compaction bandwidth becomes it. Size-tiered write amplification with `min_compaction_sources` = 4 is roughly log₄(state_per_shard / l0_sst_size_bytes). At 1 TB per shard that is log₄(16,000) ≈ 7, so 6.25 MB/s of ingest per DB drives ~44 MB/s of compaction read and as much write, and ~700 MB/s each way across 16 shards. That does not belong on Tokio threads sharing a JVM with stream operators.

In the TaskManager:

```java
settings.set("compactor_options", "null");
settings.set("garbage_collector_options", "null");
settings.set("manifest_poll_interval", "\"2s\"");
```

Then run coordinator and workers as sidecars per §7.1a, with the `SlateDb.json` shown there. Embedded compaction is fine through 10 MB/s; above that, move it out.

#### TaskManager memory per cell

Five things allocate natively per DB, and only one of them is shareable. §9.1's 1664 MiB per DB counts the two caches and the `max_unflushed_bytes` ceiling. Three more terms sit outside that accounting, and at Profile A settings they are worth more than the caches.

| Component | Scope | Profile A/B/C | Counted by `max_unflushed_bytes`? |
|---|---|---|---|
| Block + meta cache | **shareable** across DBs | 512 + 128 = 640 MiB per pool | no |
| WAL + immutable memtables | per DB | 384 MiB (the cap itself) | ✅ yes |
| Active memtable | per DB | ≤ 64 MiB (`l0_sst_size_bytes`) | ❌ **no** |
| In-flight L0 encodes | per DB | ≤ 4 × ~70 MiB = 280 MiB | ❌ **no** |
| Embedded compaction read-ahead + output | per DB | ~128 MiB typical, 1 GiB ceiling | ❌ **no** |

⚡ `max_unflushed_bytes` excludes the active memtable. `maybe_apply_backpressure` sums `wal_buffer.estimated_bytes()` and the `imm_memtable` list only, with the comment "Exclude active memtable to avoid a write lock" (`db.rs:322-342`, comment at `:326-327`). The active memtable is bounded separately by the freeze trigger, so peak resident is the cap plus one `l0_sst_size_bytes`.

⚡ Every in-flight L0 flush holds a second copy of its memtable. `build_imm_ssts` encodes the whole SST in memory before any byte is uploaded (`flush.rs:30-45`, `sst_builder.rs:358-405`), and each block in the result carries both the compressed `encoded_bytes` and the uncompressed `Arc<Block>` it came from (`format/sst.rs:226-233`, built at `:286-290`). The uploader keeps that structure alive across retries on purpose: "Build once, retry only the upload" (`memtable_flusher/uploader.rs:179-183`). Meanwhile the immutable memtable stays in `imm_memtable` until the flush lands, so during a flush the same data is resident twice. With `l0_flush_parallelism` = 4 and 64 MiB SSTs that is ~280 MiB of allocation the cap never sees.

⚡ The embedded compactor's read-ahead ceiling is 1 GiB per DB at stock settings. Peak outstanding read-ahead per input-SST iterator is `bytes_to_fetch` × `max_fetch_tasks` = 2 MiB × 4 = 8 MiB, which `config.rs:1214-1220` states outright and `compactor_executor.rs:340-344` wires up. A sorted-run source holds one SST iterator at a time (`sorted_run_iterator.rs:78`), so sources map 1:1 to iterators. Multiply: `max_concurrent_compactions` (4) × `max_subcompactions` (4) × `max_compaction_sources` (8) × 8 MiB = 1024 MiB. A single job over four L0 sources is ~128 MiB, which is the number to plan for; the ceiling is what a burst can reach. **Profile B doubles the ceiling to 2 GiB** by raising `max_compaction_sources` to 16. Bound it with `compactor_options.worker.max_concurrent_compactions` or `compactor_options.worker.bytes_to_fetch`, or move compaction out per Profile D and the term disappears from the TaskManager.

Worked totals, at P = 8 with 4 slots per TaskManager, one shared `DbCache` across every instance in the JVM:

| Cell | N | N/P | DBs/TM | per-DB peak | compaction | shared cache | subtotal | **reserve (×1.25)** | reserve if cache **not** shared |
|---|---|---|---|---|---|---|---|---|---|
| 1 MB/s | 8 | 1 | 4 | 0.71 GiB | 0.13 GiB | 0.63 GiB | 4.0 GiB | **5.0 GiB** | 7.3 GiB |
| 10 MB/s | 8 | 1 | 4 | 0.71 | 0.13 | 0.63 | 4.0 | **5.0 GiB** | 7.3 GiB |
| 100 MB/s (Profile D) | 16 | 2 | 8 | 0.71 | 0 (sidecar) | 0.63 | 6.3 | **7.9 GiB** | 13.4 GiB |

`per-DB peak` = 384 MiB cap + 64 MiB active memtable + 280 MiB encode copies. The ×1.25 is §9.4's slack for soft-limit overshoot and fragmentation. Sharing the cache is what keeps the last column from being the real number: `builder.withDbCache(shared)` with one `DbCache` built once, verified collision-safe for foyer in §16.20 and used across 8 instances in §16.12.

#### Which Flink memory knob to turn

Pin **JVM Overhead** and leave `process.size` at the pod limit. Overhead is the one component in Flink's model that means "native memory this process uses that Flink does not allocate," and it has two properties nothing else has:

- It is pure subtraction. `deriveProcessSpecWithTotalProcessMemory` takes overhead off the top and gives the remainder to Flink: `totalFlinkMemory = totalProcess - metaspace - overhead` (`ProcessMemoryUtils.java:109-121`). Nothing allocates against it.
- It stays out of the direct-memory limit. `getJvmDirectMemorySize()` is `frameworkOffHeap + taskOffHeap + network` (`TaskExecutorFlinkMemory.java:127-129`); overhead is not part of `FlinkMemory` at all, so raising it leaves `-XX:MaxDirectMemorySize` alone.

The defaults are much too small for a SlateDB reserve: `min 192m`, `max 1g`, `fraction 0.10`, and the 1 GiB max binds on any pod above 10 GiB. Pin `min` and `max` to the same value and the fraction stops mattering (`capToMinMax` clamps to min and logs, `ProcessMemoryUtils.java:329-336`).

Keeping `process.size` at the pod limit is what makes the arithmetic checkable. Flink derives `-Xmx` and `-XX:MaxDirectMemorySize` from a number that matches the cgroup, and its own sanity checks catch a config that does not add up.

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

The slack inside overhead is for what overhead is actually for: thread stacks, code cache, the JNA/uniffi glue, GC structures.

`managed.fraction: 0.0` is a second, separate change. `useManagedMemory()` is false, and with no batch operators and no Python there is no managed-memory consumer at all, so the default 0.4 reserves 5.9 GiB of a 16 GiB pod that nothing claims.

⚡ Setting it alone makes RSS worse. Managed memory is derived before task heap, and task heap is the leftover (`TaskExecutorFlinkMemoryUtils.java:148-174`), so every byte freed from managed lands in heap instead. On a stock 16 GiB pod, dropping managed to zero moves task heap from 7.13 GiB to 13.03 GiB and `-Xmx` from 7.25 GiB to 13.15 GiB. Heap is committed and kept: Flink emits `-Xms` equal to `-Xmx` (`ProcessMemoryUtils.java:348-349`) and sets no `AlwaysPreTouch`, so the heap grows into RSS and the GC does not hand it back. Managed memory is only a counter until something asks for it: `UnsafeMemoryBudget` is an `AtomicLong` and segments come from `allocateOffHeapUnsafeMemory` on demand (`MemoryManager.java:228-251`), so managed memory nobody claims costs no RSS. Pair `managed.fraction: 0.0` with a pinned overhead, or with an explicit `task.heap.size`, or leave it alone.

Do not use `task.off-heap.size` for this. It looks like the right home for native memory. It counts into `MaxDirectMemorySize` (`TaskExecutorFlinkMemory.java:128`), so it raises the JVM's own direct-buffer ceiling while SlateDB's buffers are Rust-side allocations that ceiling never governed. The result is a looser limit on the wrong allocator and no reserve.

Verified against Flink 2.3.0 and 1.20.3; the derivation code and every default above are identical in both.

Watch container RSS rather than JVM metrics. The failure mode is `exit 137` with no `OutOfMemoryError` (§9.2).

The heap that falls out of these choices is what sets GC pace, and the two changes above pull in opposite directions:

| config on a 16 GiB pod | `-Xmx` = `-Xms` |
|---|---|
| stock, nothing set | 7.25 GiB |
| `process.size: 10g` (what this section used to say) | 4.25 GiB |
| **pinned overhead 6g + `managed.fraction: 0.0`** | **8.65 GiB** |
| pinned overhead 6g, managed left at 0.4 | 4.75 GiB |

Pinning overhead alone takes 2.5 GiB off the heap; zeroing managed memory puts more than that back. The pair ends up above stock, so young GCs run no more often than they do today. GC behavior on this backend is §9.5.

#### The polling bill scales with N, not with throughput

Every manifest or `.compactions` read is LIST + GET + conditional GET: `try_read_latest_unchecked` LISTs the directory and GETs the newest file (`slatedb-txn-obj/src/object_store.rs:347-352`), then the sequenced-store boundary check reads `<root>/gc/<name>.boundary` with an `If-None-Match` conditional GET (`:160-171`, `:694-705`). The conditional GET returns 304 when nothing changed, which is cheap in bytes but still a billed request.

Per idle DB at stock intervals, roughly 7.9 requests/s: 3 from `manifest_poll_interval` (1 s), 3 from `commit_compacted_interval` (1 s, which calls `load_compactions` at `compactor.rs:553`), 1.2 from the coordinator `poll_interval` (5 s, `refresh` = compactions + manifest, 6 requests), 0.6 from the worker's jittered 5 s poll, plus GC.

| | requests/s/DB | est. $/month/DB | at N=16 |
|---|---|---|---|
| Profile A / C | 7.9 | ~$40 | ~$640 |
| Profile B (1 s polls) | ~12.7 | ~$64 | ~$1,024 |

S3 LIST at $0.005/1000 dominates, since one request in three is a LIST and LIST costs 12.5x GET. These are list-price estimates, not a bill, and they are the concrete form of the "S3 request cost unmodeled" risk in §11.

#### The one cell not to build

100 MB/s at a 1 s checkpoint interval. Each barrier is a forced memtable flush plus a manifest CAS per DB, so at N=16 that is 16 flushes and 16 CAS per second, each rewriting a manifest measured in megabytes at this state size, on top of ~700 MB/s of compaction. Restore-by-clone also mints a detached checkpoint per barrier (`SlateDbResource.java:203`), and the coordinator separately pins a 900 s checkpoint on every manifest write (§7.1b).

If you need second-scale freshness at 100 MB/s, the checkpoint interval is the wrong lever. Set it to 10 s or more and get freshness from `await_durable=false` plus the barrier flush (§18.7), which is still exactly-once.

---

## 9. Memory Model & TaskManager Sizing

### 9.1 SlateDB memory is 100% native / off-heap
The Java objects (`Db`, `WriteHandle`, returned `byte[]`) are thin FFM/Panama handles (KB); the binding uses `java.lang.foreign` (**not** JNA, despite the README's wording; verified: 240 `foreign` refs, class version 66 = **Java 22+ required to run**; see §16.3). The real memory is **native Rust allocations the JVM never sees and GC never reclaims.**

| Component | Location | Bound by | Default |
|---|---|---|---|
| Block cache (in-mem SST blocks) | **off-heap** | `DbCache.max_capacity` | **512 MiB** (`DEFAULT_BLOCK_CACHE_CAPACITY`) |
| Metadata cache (indexes + bloom filters) | **off-heap** | split-cache meta capacity | **128 MiB** (`DEFAULT_META_CACHE_CAPACITY`) |
| WAL + **immutable** memtables | **off-heap** | `max_unflushed_bytes` | **1 GiB** |
| **Active** memtable | **off-heap** | `l0_sst_size_bytes`, **not** the cap above | 64 MiB (`db.rs:326-327`) |
| **In-flight L0 encodes** | **off-heap**, uncounted | `l0_flush_parallelism` × SST size × ~1.1 | ~280 MiB (§8.1) |
| **Embedded compaction read-ahead + output** | **off-heap**, uncounted | see §8.1 | ~128 MiB typical, 1 GiB ceiling |
| Bloom filters (see §5B) | **off-heap** (in meta cache) | `bits_per_key` | 10 bits/key, default-on ≥1000 keys |
| Scan read-ahead | **off-heap**, pinned during scan | `ScanOptions.read_ahead_bytes` | 1 byte -> one block (`config.rs:372`) |
| Object-store cache (optional) | **local disk** | `object_store_cache_options` | off; 16 GiB if enabled, 4 MiB parts |

**The default `DbBuilder` auto-installs a populated `SplitCache`** (confirmed in `db/builder.rs`: `default_db_cache()` -> `SplitCache::new().with_block_cache(DEFAULT_BLOCK_CACHE_CAPACITY).with_meta_cache(DEFAULT_META_CACHE_CAPACITY)`). Only `withDbCacheDisabled()` sets it to None.

Feature-gate status: RESOLVED (✅ cache is ON in the published JAR). The caches are `#[cfg]`-gated on the `foyer`/`moka` Cargo features. Verified: `bindings/uniffi/Cargo.toml` declares `slatedb = { features = ["all"] }`, and core `slatedb/Cargo.toml` defines `all = [.., "foyer", "moka", ..]` (core `default` is also `["aws","foyer"]`). **So the published `io.slatedb:slatedb-uniffi` JAR ships with both cache backends compiled in, and `default_db_cache()` installs a populated `SplitCache` (foyer-backed by default).** You are on the **cache-ON** path below. Both `newFoyerCache(...)` and `newMokaCache(...)` are available if you construct a cache explicitly.

```
per-DB native footprint (defaults, MiB):
  block 512 + meta 128 + unflushed 1024                     = 1664 MiB (1.63 GiB)  ← the bounded terms
  + active memtable 64 + L0 encodes 280 + compaction ~128    = 2136 MiB (2.09 GiB)  ← peak, what the cgroup sees
  cache OFF (withDbCacheDisabled), same three extra terms     = 1496 MiB (1.46 GiB)
```
The first line is what the settings promise. The second is what the process holds at peak, because three of the terms are outside `max_unflushed_bytes` (§8.1 "TaskManager memory per cell" derives each one). Size containers off the second line. Only the 640 MiB of cache is shareable across DBs; the other 1496 MiB is per DB.

### 9.1a Foyer vs Moka, the two block-cache backends

The "block cache" above (`DbCache`) has two interchangeable implementations, both compiled into the published JAR. Both cache the same thing (decoded SST blocks, index, and filters, keyed by SST id) and implement the same `DbCache` trait, so which one you pick is an operational call. One caution: this in-memory block cache is a different layer from the object-store disk cache (§9A), and §9.1b spells out the distinction.

| | **Foyer** (`newFoyerCache`) | **Moka** (`newMokaCache`) |
|---|---|---|
| Default? | ✅ **Yes**: `default_db_cache()` is foyer-backed (core `default = ["aws","foyer"]`) | No; opt-in via `DbCache.newMokaCache(...)` |
| Tiering **from Java** | ⚠️ **Memory only.** The uniffi binding exposes `FoyerCacheOptions {maxCapacity, shards}` and constructs the **in-memory** `FoyerCache` (see §9.1b). | **Memory only** |
| Tiering in Rust core | Rust core *also* has `FoyerHybridCache` (memory+disk NVMe), but it is **not bound** in slatedb-uniffi 0.14.1 | — |
| Lineage | Rust-native, purpose-built for hybrid caching | Port of Java's Caffeine (W-TinyLFU eviction) |
| Miss coalescing | dedup-aware `fetch` (concurrent misses for one key share a single load) | via the trait's default loader |

**Which to pick for Flink:**
- Moka is a port of Caffeine, W-TinyLFU eviction, `time_to_live`/`time_to_idle` knobs. Prefer it when you want the idle/TTL eviction behavior. This is what `FlinkShardPerBucketParallelE2E` used (shared moka cache per subtask, §16.12).
- Foyer is the default, and also memory-only *as reachable from Java*. Fine for the common case (one bounded in-memory block cache per subtask).
- Neither foyer nor moka touches local disk from Java. The hybrid/disk tier is a separate Rust type (`FoyerHybridCache`) not wired into the binding. If you want SlateDB's cache on local SSD, that's the **object-store disk cache** (a different layer), configured via `object_store_cache_options.root_folder`; see §9.1b + §9A + verified §16.21.
- Either backend is **shareable across many DB instances** and collision-safe (§4.1, §12.7, verified for foyer in §16.20), which is what collapses the per-instance memory multiplier.

### 9.1b Two different "disk caches"; don't confuse them (⚡ verified §16.20/§16.21)

| | **Foyer BLOCK cache** (`DbCache.newFoyerCache`) | **Object-store cache** (`object_store_cache_options`) |
|---|---|---|
| Layer | Caches **decoded SST blocks/index/filter** (post-parse, in the LSM read path), keyed by `CachedKey{scope_id, sst_id, block_id}` | Caches **raw SST *parts* / bytes** at the object-store boundary (a local mirror of S3 objects) |
| On disk from Java? | ❌ **No**, memory only (`FoyerCacheOptions` has no dir; `FoyerHybridCache` unbound) | ✅ **Yes**: set `root_folder` to a path -> SlateDB writes cache part-files there (§16.21: 768 files materialized) |
| How to configure the dir | n/a (no disk tier reachable) | `settings.set("object_store_cache_options.root_folder", "\"/mnt/ssd/slatedb-cache\"")` |
| Shareable across DBs? | ✅ yes, one `DbCache` -> many `withDbCache(...)`, collision-safe (§16.20) | Each DB opens its own; the `root_folder` is per-DB (mind the §9A per-DB cap) |
| Purpose | avoid re-reading+re-parsing hot blocks | avoid cold **S3 round-trips** by serving parts from local SSD |

You cannot put foyer's cache on disk from Java. Use the **object-store disk cache** via `root_folder` instead (§9A, §16.21). The two layers are complementary: object-store cache saves the S3 fetch; block cache saves the re-parse.

### 9.1c Reads populate the cache; so does the L0 flush (⚡ verified in source, corrected)

The block cache (§9.1a) caches **decoded SST blocks** keyed by `CachedKey{scope_id, sst_id, block_id}`. Unflushed data has no `sst_id`, so it cannot be a cache entry, and a just-written record is served directly from the memtable (§16.15). The block cache plays no role for unflushed data.

**Read path** (`reader.rs::build_iterator_sources`):
```
write_batch → active memtable → immutable memtables → segments (L0 SSTs + sorted runs)
   (newest) ──────────────────────────────────────────────────────────────► (oldest)
                                                    └── ONLY this tier consults/populates the block cache
```

⚠️ Correction to this section's earlier claim that only reads populate the cache. The L0 flush is write-through. `upload_segment_sst` calls `upload_sst(&sst_id, &sst.encoded, true)` (`memtable_flusher/uploader.rs:223`, `write_cache = true`), and `TableStore::write_sst` under that flag inserts every block of the SST plus its index (`tablestore.rs:393-409`). Filters are inserted on every SST write regardless of the flag (`:411-416`, `cache_filters` at `:443-452`). Verified against the 0.14.1 tag, not just the working tree.

Which writers populate what:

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
Point-gets use a dedup-aware `fetch_block` path where concurrent misses for the same block share one loader (`tablestore.rs:846`). Multi-block reads coalesce uncached blocks into one GET per contiguous run (`tablestore.rs:952`).

**Three consequences for Flink:**
- **`cache_blocks` is a per-read knob** (`ReadOptions.setCacheBlocks(false)`). A bulk scan can skip cache insertion, so it does not evict your hot point-get working set. Compaction already sets it false with the comment "don't clobber the cache" (`compactor_executor.rs:345`).
- A checkpoint barrier flush does NOT cool the cache; it warms it. The freeze writes decoded blocks straight in, so the keys just written stay hot. Each barrier pushes up to one L0 SST of decoded blocks through the cache, which evicts that much read-path working set. On a small shared cache with many DBs, the flush and the read path fight for the same pool.
- A rescale clone still starts cold. The clone inherits SSTs nothing in this handle wrote, and the new `DbCacheWrapper` gets a fresh `scope_id` (`db_cache/mod.rs:611`), so even a shared pool holds no entries this handle can see. `Db.warmSst(ssTableId, List<CacheTarget>)` exists but is opt-in. Budget for a cold-read spike after every rescale restore (§18.2).

### 9.2 Which Flink memory section: none that Flink manages

- ❌ Not JVM Heap: native, and GC doesn't see it.
- ❌ Not Managed Memory: `useManagedMemory()` returns `false` (`SlateDbStateBackend.java:245`). RocksDB gets managed memory because it takes a `WriteBufferManager` and a shared `LRUCache` that Flink builds out of its own segments and hands in. SlateDB's equivalents (`max_unflushed_bytes`, `DbCache`) are sized by its own settings and allocated by Rust, so Flink can neither hand it a budget nor count what it took.
- ❌ Not Task Off-Heap: it counts into `-XX:MaxDirectMemorySize` (`TaskExecutorFlinkMemory.java:128`), which governs JVM direct buffers and has no bearing on Rust allocations.
- ✅ JVM Overhead, the only component that is pure subtraction: `totalFlinkMemory = totalProcess - metaspace - overhead` (`ProcessMemoryUtils.java:109-121`), and which stays out of the direct-memory limit. The defaults (`min 192m`, `max 1g`, `fraction 0.10`) are far too small, so pin `min` and `max` to the reserve plus slack. Worked config per profile in §8.1 "Which Flink memory knob to turn".

**Consequence:** `container RSS = Flink's full budget + SlateDB's native footprint`. The cgroup OOM-kills the TaskManager with **no `OutOfMemoryError`, no heap dump, no JVM metric anomaly** — just `exit 137`. The only lever is subtraction: give Flink a smaller budget than the container and let the gap be SlateDB's (§9.4 step 1, worked numbers in §8.1).

### 9.3 OOM risk, spilling, and limits
- The risk is structurally high and silent. ~2.1 GiB/DB at peak × slots (8 slots = 17 GiB unaccounted native).
- SlateDB does not spill to disk under memory pressure. It evicts cache and applies write backpressure instead, and never pages in-memory structures to local disk.
- You can limit it, but **the limits are soft.** The block cache evicts asynchronously, so a 512 MiB cache can transiently exceed 512 MiB. `max_unflushed_bytes` is firmer but still not an instantaneous cap.

### 9.4 Sizing recipe
```
per-DB peak       = max_unflushed_bytes + l0_sst_size_bytes          (active memtable, uncapped)
                  + l0_flush_parallelism × l0_sst_size_bytes × 1.1  (in-flight encodes)
                  + compaction read-ahead                            (0 if compaction is a sidecar)
container reserve = per-DB peak × DBs_per_TM
                  + shared cache pool (block + meta, once per JVM if shared)
                  ×1.25                                              (soft-limit + fragmentation slack)
```
Per-cell worked totals are in §8.1 "TaskManager memory per cell". At Profile A that is 728 MiB per DB plus one 640 MiB pool.

1. **Reserve native headroom Flink won't touch:** leave `taskmanager.memory.process.size` at the pod limit and pin `taskmanager.memory.jvm-overhead.min` = `.max` = reserve + ~1 GiB of real JVM native. Overhead is the only component Flink subtracts without allocating and without counting into `-XX:MaxDirectMemorySize`. Add `taskmanager.memory.managed.fraction: 0.0`, since nothing on this backend consumes managed memory — but only together with the pinned overhead, because managed memory is derived before task heap and freeing it otherwise inflates the committed heap instead (§8.1 "Which Flink memory knob to turn"). Shrinking Total Flink Memory instead gets to the same reserve while hiding the pod size from Flink's own sanity checks.
2. **Cut the two dominant defaults:** `max_unflushed_bytes` 1 GiB -> 384 MiB (biggest win); block cache 512 MiB -> small or `withDbCacheDisabled()` on many-DB TMs. ⚠️ 384, not the 64–128 MiB this line used to say: the flush pipeline needs `l0_flush_parallelism` × `l0_sst_size_bytes` = 256 MiB in flight, and a cap below that trades memory for a write stall (§8.1, Profile A). Go under 256 MiB only if you cut `l0_sst_size_bytes` to match.
3. **Share one `DbCache` across every DB in the JVM** (`builder.withDbCache(shared)`, §4.1, verified §16.20). This is the difference between one 640 MiB pool and 640 MiB × DBs_per_TM.
4. **Minimize DB count per TM:** shard-per-bucket, or fewer slots.
5. **Monitor container RSS directly** (not JVM metrics); alert as RSS approaches the cgroup limit; watch cache size / unflushed bytes via SlateDB's metrics recorder.
6. Apply the **~1.25 safety factor** for soft-limit overshoot + fragmentation; validate with a soak test (the factor is a rule-of-thumb, not a SlateDB measurement).

### 9.5 GC: what the reserve costs, and what the FFI boundary costs

Three separate questions get conflated here, and only one of them is about garbage collection.

The native reserve costs no GC. Caches, memtables, and encode buffers are Rust allocations, invisible to the collector, so it never scans or reclaims them. Raising `jvm-overhead` from 1 GiB to 6 GiB adds zero collections. It hands the JVM nothing; it takes memory away.

The heap that results does set GC pace. Time between young collections is roughly young-gen size over allocation rate, and the collector sizes young gen out of the heap, so `-Xmx` sets the interval. The table in §8.1 has the four options; the recommended pair lands at 8.65 GiB on a 16 GiB pod, above the 7.25 GiB stock default, so young GCs run no more often than they do now.

What allocates is the FFI boundary, once per operation. This is a function of read throughput, not of the reserve:

| Per | Allocates | Where |
|---|---|---|
| read returning a value | one `byte[]`, sized by the value, copied out of the Rust buffer | `FfiConverterByteArray.java:8-13` |
| async call | a `UniffiFreeingFuture`, a handle-map entry | `UniffiAsyncHelpers.java:48-70`, `:101` |
| poll round per async call | one `CompletableFuture<Byte>`, and `pollUntilReady` recurses on every `POLL_WAKE` | `UniffiAsyncHelpers.java`, `pollUntilReady` |

All of it is short-lived and dies in young gen, which is the cheap case. It scales with reads per second and value size; state size and cache size are irrelevant to it. At `max-in-flight-reads: 256` (`SlateDbOptions.java:47-51`) a batch allocates 256 of each, plus one more future per wake round. If GC pressure shows up on this backend, that is the source. The levers are `state.backend.slatedb.executor.max-in-flight-reads` and value size; memory config will not help.

The write path is better behaved. `lowerIntoRustBuffer` copies into a Rust-owned buffer from `RustBuffer.alloc` (`FfiConverter.java:37-48`), so the copy lands off-heap and the Java array it came from is the caller's, already live.

⚠️ Handle cleanup runs on phantom references. Every uniffi handle registers a `PhantomReference` with a background daemon thread (`UniffiBackpressureCleaner.java:87-97`, thread at `:27-41`). Phantom references are the most expensive kind for the collector to process, and the handle's native memory is not freed until the cleaner thread drains the queue. Long-lived handles are fine: one `Db`, one `Admin`, one `ObjectStore` per subtask. `DbIterator` is the one to watch, since an iterator per record would enqueue phantom-reachable objects at record rate and defer native frees to a single thread. The binding mitigates this by draining up to 8 pending cleanups inline on every `register()` call (`:46-54`), which turns a backlog into caller-side latency rather than unbounded growth. Closing iterators explicitly avoids the question; `clean()` is idempotent via CAS, so manual close and GC-triggered close cannot both run (`:100-113`). MapState iteration is not implemented yet (§15.7 phase 5, `SlateDbStateExecutor.java:324-335`), so nothing in the backend creates a `DbIterator` today. Phase 5 should.

GC cannot save you from the container limit. A Full GC frees no SlateDB memory, and the JVM has no idea the cgroup is nearly full, so there is no collector of last resort before `exit 137`. That is §9.2's silent-OOM point seen from the GC side.

---

## 9A. Local Disk Usage & Contention

SlateDB uses **almost no local disk by default**. Three disk paths exist; only one is significant, and it is opt-in.

| Path | Default | Local disk |
|---|---|---|
| Primary data (SSTs, WAL, manifest) | — | **None locally**, all in object storage. SlateDB's core premise; the durable path never touches local disk. |
| Object-store disk cache (`object_store_cache_options`) | **OFF** (`root_folder = None`) | **0 by default.** When enabled (set `root_folder`), caches SST parts locally to avoid S3 reads. **This is the only local-disk cache reachable from Java** (verified §16.21). |
| Foyer hybrid-cache disk tier | not configured | 0, and **not reachable from the Java binding** in 0.14.1 (`FoyerHybridCache` is unbound; §9.1b). Rust-only. |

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

### Can SlateDB compete for disk with other Flink processes?
By default no, because SlateDB writes no meaningful local disk. Turn the disk cache on and it can, with three cautions:

1. The 16 GiB default cap is per-DB, so 8 slots means a 128 GiB budget. **Always set `max_cache_size_bytes` explicitly.**
2. It contends with Flink's own disk needs: RocksDB SSTs, the checkpoint dir, `io.tmp.dirs`. A shared volume means contention for space and IOPS.
3. The cap is soft. Eviction runs on a `scan_interval` rescan (1 h default), so usage can drift above the cap between scans.

### Object-storage space reclaim lags compaction by ~15 min (⚡ verified, §16.13)
Compaction drops old SSTs from the manifest but does not delete the files; a background GC deletes orphans later. Physical deletion is gated by a hardcoded 900s compactor checkpoint, not by `min_age` (§16.13). Steady-state object-store usage = live state + ~15 min of post-compaction orphans. The 900s window is not tunable from Java.

### Recommendations
- Leave the disk cache OFF by default. The in-memory block cache already absorbs hot reads. Enable it only if cold-read S3 latency is a measured problem.
- If enabled, set `max_cache_size_bytes` explicitly and place `root_folder` on a **separate volume** from RocksDB and Flink tmp/checkpoint dirs.
- The hybrid design (§13) is the sharpest contention point. Separate volumes, or skip the disk cache.
- A standalone compactor (§7) runs on its own host, isolating its disk cache from the TM.

> §15.6 compares SlateDB, ForSt, and Cobble disk layouts side by side, including recovery and restore behavior.

---

## 10. Configuration Reference

### SlateDB (via `Settings.set("<dotted.key>", "<value>")`)

Values are **JSON**, so strings and enums need embedded quotes (§16.11). Pick per-cell values from §8.1.
```
l0_max_ssts_per_key            = 24          # raise from 8 to survive bursts
l0_max_ssts                    = 24
max_unflushed_bytes            = 402653184   # 384 MiB (from 1 GiB); see §8.1 before going lower
l0_sst_size_bytes              = 67108864    # 64 MiB — a ceiling on SST size, not a floor
flush_interval                 = "100ms"     # quoted: humantime string
manifest_poll_interval         = "1s"        # the writer's only escape from an L0 stall
compression_codec              = "Zstd"      # PascalCase, quoted (§16.22)
compactor_options.worker       = null        # coordinator stays local, merging moves out
compactor_options              = null        # both roles move out (§7.1a)
compactor_options.poll_interval              = "1s"  # lower toward 1s for faster reaction
compactor_options.max_concurrent_compactions = 2      # lower if embedded
compactor_options.scheduler_options.min_compaction_sources = "8"   # ⚠️ quoted: HashMap<String,String>
compactor_options.scheduler_options.max_compaction_sources = "16"  # ⚠️ likewise
compactor_options.worker.max_concurrent_compactions = 2   # halves the embedded read-ahead ceiling (§8.1)
compactor_options.worker.bytes_to_fetch             = 1048576  # 1 MiB, from 2 MiB
garbage_collector_options      = null        # also Some() by default; also runs on TM threads
object_store_cache_options.root_folder = "/mnt/ssd/slatedb-cache"  # optional local disk read cache
```
`Settings.set` walks the dotted path over the serialized JSON and materializes null intermediates on the way (`bindings/uniffi/src/settings.rs:130-167`), so a nested key works even when its parent is currently `null`.
Plus builder-level: `withDbCacheDisabled()` / `withDbCache(cache)` with explicit `max_capacity`.

### Flink TaskManager (`flink-conf` / config)
```
taskmanager.memory.process.size          = <pod limit>   # keep these equal, don't understate the pod
taskmanager.memory.jvm-overhead.min      = <reserve + ~1g>   # pin min = max; this is THE reserve knob
taskmanager.memory.jvm-overhead.max      = <same value>      # defaults 192m/1g/0.10 are far too small
taskmanager.memory.managed.fraction      = 0.0           # no consumer here; only WITH the pin above (§8.1)
# NOT taskmanager.memory.task.off-heap.size: counts into -XX:MaxDirectMemorySize, governs JVM buffers only
```

---

## 11. Risks Summary

| Risk | Severity | Mitigation |
|---|---|---|
| **Object store MUST support conditional writes (VERIFIED, RFC 0001 + txn-obj source):** manifest CAS + single-writer fencing rely on `put_if_not_exists`/`If-Match`; S3 only gained this Aug-2024, some S3-compatible stores lack it | **High (adoption gate)** | verify the target store supports conditional PUT (or use the DynamoDB/MySQL txn-store fallback); **never verified in PoC, only `file://`/`memory://` tested** (§18.1) |
| **Detached-checkpoint lifecycle unmanaged (RFC 0004/0005):** SlateDB cp expiring before the Flink checkpoint that references it -> unrestorable state; no-expiry -> unbounded SST/manifest leak | **High** | `lifetime=None` (or `refreshCheckpoint`) so the SlateDB cp outlives the retained Flink checkpoint; `deleteCheckpoint` the prior one; retire old clone generations (§18.2) |
| Silent container OOM (native memory unaccounted) | **High** | §9.4 reserve + trim + RSS monitoring. ⚡ `max_unflushed_bytes` is not the whole footprint: the active memtable, in-flight L0 encodes, and compaction read-ahead sit outside it, ~2.1 GiB/DB at peak against the 1.66 GiB the settings imply (§8.1, §9.1) |
| Write stall -> checkpoint timeout (compaction lag) | **High** | raise `l0_max_ssts_per_key`, sidecar compactor, lower `poll_interval` — §8.1 has per-throughput values and the `min_compaction_sources + p × L` inequality they satisfy |
| **Exactly-once: writer reopen resurrects post-barrier WAL (VERIFIED, `fence.rs`); clone-restore is the fix (VERIFIED safe, `clone.rs`)** | **High (mechanism now sound)** | **MUST clone-from-pinned-checkpoint on restore, never plain writer reopen** (§6.6); or idempotent/`merge`-only writes. Both reader-pinned and single-source clone paths confirmed to exclude post-checkpoint WAL (§12.8) |
| **Failover fencing window: zombie writer keeps writing until next CAS fails (VERIFIED, manifest RFC)** | **High** | only neutralized by pinned-checkpoint restore (above); coupled to §12.8 |
| **Pre-1.0 on-disk/manifest format stability** (0.14.1): a format change could make checkpointed state unreadable on upgrade | **High (operational)** | pin exact SlateDB version; plan state migration for any upgrade; no downgrade path |
| **Zero production precedent.** SlateDB-behind-Flink is unproven; every hand-rolled part (rescale merge, clone-chain GC, checkpoint coord) is battle-untested | **High** | prototype + soak test before trusting; prefer §13 hybrid where SlateDB is a cold side-store |
| **S3 tail latency (p99/p999 = 100s ms–s), not median** drives checkpoint timeouts on blocking reads | **High** | keep cold tail rarely read; async path; generous checkpoint timeout; benchmark before committing |
| **S3 request cost unmodeled:** N manifest polls/5s + compaction + per-miss GET | Med–High | now modeled: ~7.9 req/s per idle DB, LIST-dominated, ~$40/mo/DB at list price (§8.1). Still an estimate, not a bill |
| Rescale byte-copy cost (downscale) + clone-chain GC | Med | shard-per-bucket; reference-aware GC; periodic compaction |
| Internal Flink API drift (`KeyGroupRangeAssignment`) | Med | pin Flink version; treat as operational, not `@Public` |
| Building the async-state mailbox dance | Med | if you reach here, reconsider ForSt |
| Runtime-internal / roadmap features (DB split/merge) | Low | don't design against RFC-only features. ⚡ Distributed compaction is **shipped**, not roadmap — protocol + CLI verified, §7.1 |
| **[Hybrid]** Data loss if hot cleared before cold write durable | **High** | write-cold-before-clear-hot ordering (§13.4) |
| **[Hybrid]** Cold-miss read blocks task thread -> checkpoint timeout | **High** | ensure cold tail is rarely read; else async/mailbox path (§13.6), which signals wrong tier boundary |
| **[Hybrid]** Tiers disagree on key ownership after rescale | **High** | identical `maxParallelism`/key groups across both tiers (§13.5) |
| **[Hybrid]** Timer explosion (one demotion timer/key) | Med | coalesce into time-bucket timers (§13.7) |

---

## 12. Open Questions (verify before building)

1. ~~**Java accessor names**~~ ✅ **RESOLVED.** See §5A. Remaining sub-item: `CloneSourceSpec` exact Java construction (Record vs. constructor) — confirm from the JAR.
2. ~~**Published JAR cache feature flags**~~ ✅ **RESOLVED.** JAR ships with cache ON (~2.1 GiB/DB at peak with defaults). See §9.1.
3. **`with_compactor_builder` in the Java binding:** exists in Rust; unconfirmed whether exported to Java (likely Rust-only).
4. **`Admin` construction in Java:** `AdminBuilder(path, store).build()` (sync) confirmed at Rust export level; confirm the exact generated Java signature.
5. **Fragmentation safety factor (~1.25):** a native-allocator rule-of-thumb, not a SlateDB measurement. Validate with a soak test under real workload.
6. ~~**Concurrent standalone-compactor + live-writer fencing details:**~~ ✅ **CLOSED.** The `.compactions` claim protocol is shipped: statuses at `compactor_state.rs:246`, worker CAS claim at `compaction_worker.rs:331`, coordinator heartbeat-reclaim at `compactor.rs:734`. Many workers per DB is supported; many coordinators fences the loser and poisons its DB handle (§7.1b). Still untested under real concurrency (§11).
8. ~~**SHOWSTOPPER — clone-from-checkpoint WAL exclusion**~~ ✅ **RESOLVED (safe).** Clone reads the parent manifest at `checkpoint.manifest_id`; `copy_wal_ssts` bounds WAL copy to the checkpoint's state. Post-checkpoint WALs are excluded. Exactly-once restore via clone-from-pinned-checkpoint is sound. Three residuals (not blockers): (a) no test specifically plants a post-checkpoint WAL and asserts exclusion; (b) rests on `create_checkpoint` correctly snapshotting `next_wal_sst_id`; (c) the clean WAL-copy path is guarded by `clone_sources.len() == 1`; multi-source merge may differ.
9. **Failover fencing timing:** confirmed a zombie writer can persist writes until its next CAS fails (write-time detection). Confirm the worst-case window against your Flink failover timing; neutralized only by pinned-checkpoint restore (§6.6, coupled to #8).
10. **Latency + S3-cost benchmark:** no measurement done; "ms reads" is median-optimistic (p99/p999 far higher). Benchmark real read latency (incl. tail) and model S3 request cost under representative load before committing.
11. **⚠️ Object-store conditional-write support (the #1 thing to verify, §18.1).** Manifest CAS + single-writer fencing require `put_if_not_exists`/`If-Match` (VERIFIED in the txn-obj source). Confirm your **exact** target store/endpoint supports conditional PUT: AWS S3 only since Aug-2024; some S3-compatible stores don't. Never exercised in the PoC (`file://`/`memory://` only). If unsupported, you need the DynamoDB/MySQL txn-store fallback (RFC 0001); confirm the 0.14.1 binding even exposes that path.
12. **Detached-checkpoint lifetime vs. Flink retention (§18.2):** confirm `createDetachedCheckpoint` lifetime/refresh/delete semantics from Java and design the protocol so the SlateDB cp outlives the retained Flink checkpoint but doesn't leak. Untested.

7. ~~**Shared-cache key namespacing**~~ ✅ **RESOLVED (safe to share).** Each `Db` gets a unique `scope_id` via `DbCacheWrapper`. Sharing one `DbCache` across all N/P shards is correctness-safe (§4.1). Verified in source and by running (§16.12, §16.20).

---

## 13. Hybrid Tiered State: RocksDB (hot) + SlateDB (cold)

Keep the **hot working set on RocksDB** (µs latency, full Flink integration) and **offload the cold tail to SlateDB**. This confines §1-§9's painful parts to data that is rarely touched.

Core difficulty: **two state stores with different checkpoint and rescale lifecycles that must stay mutually consistent across failures.**

### 13.1 What does the tier boundary key off?

- **(A) Recency / access-age:** demote a key when untouched for the tier window (e.g. 1 day). Whole values move hot/cold. **Designed as primary below.**
- **(B) Event-time within a key:** split a single key's value across tiers by time range. Substantially more involved. Not designed here.

### 13.2 Two architectures

**Pattern 1: Write-through mirror (SlateDB = source of truth, RocksDB = TTL cache).**
Every write goes to both. Reads check RocksDB first, fall through to SlateDB on miss.
- ✅ Consistency is trivial — SlateDB always holds everything.
- ❌ Not real offload — S3 write cost + backpressure risk (§8) on every write.

**Pattern 2: True tiering / demotion.**
RocksDB holds hot exclusively; data ages out to SlateDB.
- ✅ Real offload: S3 write only on demotion; RocksDB stays small.
- ❌ You own hot-to-cold migration and its consistency across two checkpoint lifecycles.

**Recommendation:** Default to Pattern 1 if you can afford mirrored writes. Choose Pattern 2 only if the S3-write savings justify the complexity. Pattern 2 is specified below.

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
        // ---- DEMOTION — ORDER IS LOAD-BEARING (§13.4) ----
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

### 13.4 Consistency contract (the part that bites if skipped)

Both tiers checkpoint at the **same Flink barrier** but as separate artifacts. One invariant:

> **At every barrier: `hot ∪ cold` covers all live data, and where a key exists in `hot`, hot is authoritative.**

Three enforcing rules:
1. **Write-cold-before-clear-hot.** Never `hot.clear()` until the SlateDB write is durable. Clearing first then crashing = data loss.
2. **Hot-wins-on-read.** Read RocksDB first; fall through to SlateDB only on miss.
3. **Tie SlateDB's checkpoint id into Flink state** so both tiers restore to the same logical point.

Why the ordering is sufficient. Flink synchronizes `onTimer()`/`processElement()` and snapshots at clean record boundaries ("barriers never overtake records"). So `onTimer` runs to completion; a barrier cannot land between `cold.put()` and `hot.clear()`. Per key at any barrier, you are either fully before the demotion or fully after, never torn.

> **Subtlety:** Flink's guarantee covers `hot.clear()` but not `cold.put()` (an external side effect). On recovery, you may get a duplicate (hot restored + a cold copy). "Hot wins" absorbs it. You get **at-least-once with hot-wins dedup**, not free exactly-once.

### 13.5 Rescale: tiers must agree on key ownership

- Hot (RocksDB): Flink rescales automatically.
- Cold (SlateDB): hand-rolled per §6.4.
- Both tiers must partition by the same key groups with the same `maxParallelism`. This is the single most important cross-tier constraint. Shard-per-bucket with buckets = key-group ranges aligns naturally with Flink's redistribution and gives zero-copy cold rescale (§4).

### 13.6 The blocking-read problem and the async/mailbox path

A hot-miss `await(cold.get(...))` parks Flink's task thread for the full S3 round trip:
- Throughput collapses to ~`1 / S3-latency` per subtask on cold misses.
- Barriers can't be processed while parked — checkpoints stall/time out.

Acceptable **only if cold misses are genuinely rare**. If cold is hit often, you need a non-blocking path:

> **Flink 2.3:** use native async state (`enableAsyncState()`, `asyncValue()`, etc.). The framework manages mailbox/continuation internally. Async state is designed for Flink-managed state (ForSt); on 2.3, ForSt may obviate this whole DIY design (§0).
>
> **Flink 1.20:** no async state API exists. A non-blocking cold read requires a **custom operator**:
> - **`AbstractStreamOperator<Out>`** (V1): implements `YieldingOperator`, capture `MailboxExecutor` from `setMailboxExecutor` (no getter).
> - **`AbstractStreamOperatorV2<Out>`** (V2): `StreamOperatorParameters.getMailboxExecutor()`. Cleaner route on 1.20.
>
> Both are lower-level than a ProcessFunction. This is the only non-blocking option on 1.20.

Mechanism (1.20 custom operator; on 2.3 prefer `enableAsyncState()` instead):
1. On a hot miss, **do not `await`.** Fire `cold.get(key)` (returns a `CompletableFuture` immediately) and return from `processElement` without emitting yet, freeing the task thread.
2. The future completes on SlateDB's Tokio thread, where **touching Flink state is illegal** (state access is task-thread-only). So schedule the continuation onto the operator's **`MailboxExecutor`**, the queue the task thread drains between records (the same primitive `AsyncWaitOperator` uses):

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

Mailbox continuations are serialized with element/timer/barrier handling, so §13.4 still holds.

**The catch:** drain all in-flight `cold.get` continuations before the snapshot completes. Override `prepareSnapshotPreBarrier`/`snapshotState` and block until pending futures resolve. Also bound in-flight requests. Building this correctly means re-implementing Flink 2.0's async state framework by hand.

Rule of thumb:
- Cold reads rare (either version): blocking `await` in a `KeyedProcessFunction`. Skip the async complexity.
- Cold reads frequent on 1.20: custom-operator mailbox path, or re-tier.
- Cold reads frequent on 2.3: use **ForSt** via `enableAsyncState()` instead (§0). The DIY SlateDB cold tier mainly earns its keep on 1.20.

### 13.7 Hybrid-specific gotchas

- TTL gives no demotion hook. Flink State TTL deletes; it never hands you the value. **Explicit timers are the only demotion mechanism.** If you also set a hot-state TTL as a backstop, make it strictly longer than the demotion window.
- Timers explode. One timer per key = millions of timers. **Coalesce into time buckets** (`alignToBucket`).
- Two checkpoints = two failure surfaces. Budget `snapshotState` time against the checkpoint timeout.
- Memory is additive. RocksDB (Managed Memory) + SlateDB native (§9, unaccounted). Size the TM for both.
- Demoted data needs GC. Clone-chain SSTs need reference-aware GC (§6.5).

### 13.8 Verification provenance
`onTimer`/`processElement` sync guarantee: Flink 1.20 and 2.3 docs. TTL no-callback: 1.20 State docs. Record-boundary snapshots: stateful-stream-processing docs. `MailboxExecutor` on 1.20: V1 via `YieldingOperator.setMailboxExecutor` (`@Internal`), V2 via `StreamOperatorParameters.getMailboxExecutor()` (`@Experimental`); not on `RuntimeContext` in either version.

---

## 14. Resharding & Changing Bucket Size

Changing bucket size = changing N (shard count) = state migration, not a config change. How painful it is depends on one design choice made before you ever reshard (§14.1).

**Two things you must not conflate:**
- **Bucket size** = key groups per shard. Changeable (§14.1 free, or §14.3 offline).
- **`maxParallelism`** = total key-group count. **Fix generously once, never change** (changing it rehashes every key). Key groups are the fixed atomic unit; resharding redraws bucket boundaries over them.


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

  RULE: resharding only redraws bucket boundaries OVER key groups — never splits
  within a key group. So set physical granularity fine + maxParallelism high NOW.
```

### 14.1 Recommended: decouple *logical shard* from *physical DB*, and resharding is free

Choose a **fine, fixed physical shard granularity once** (e.g. 512-1024 physical shards) and never physically reshard. "Bucket size" becomes a routing-layer knob: how many physical shards a subtask opens.

- "Change bucket size" = change the shard-to-subtask mapping = zero data movement. Same operation as rescale (§4).
- This mirrors how Flink/RocksDB/ForSt work internally (key groups = fine fixed unit; parallelism just regroups them).
- **Cost:** many small physical DBs bring the N/P overhead of §4.1. Mitigated by shared cache, sidecar compaction (§7), trimmed `max_unflushed_bytes`.

### 14.2 Split/merge primitives: what's shipped

- ❌ **No native DB split or merge**; both are "under development."
- ✅ Clone with projection = the split tool. Projection lives on `CloneSourceSpec.projection_range: Option<KeyRange>`. Semantics: projection limits visible keys; the clone still references the full parent SSTs (shallow). Storage does not shrink until compaction rewrites in-range-only data. **Expect transient storage growth after a split.**
- ✅ **Scan-copy = the merge tool** (and split fallback): `scan(KeyRange)` each source, `put` into the target DB.

### 14.3 Offline physical-reshard procedure (only if §14.1 wasn't followed and a physical shard is now too coarse/fine)

A maintenance-window operation:
1. **Flink savepoint:** quiesce the job; no in-flight writes.
2. **Detached checkpoint per physical shard** (`admin.createDetachedCheckpoint`); pin the UUIDs.
3. **Split** a shard: two clones from the same checkpoint, each with a `CloneSourceSpec` carrying `withCheckpoint(path, uuid)` **and** a `projection_range` `KeyRange` for one half's key-group byte-range, producing two new DBs.
   **Merge** shards: `scan` each source's key-group range, then `put` into one new DB.
4. **Rewrite the shard map** (key-group -> physical DB -> subtask); persist as job config / in union operator state.
5. **Restore from the savepoint** against the new shard map; each subtask opens its newly-assigned DBs.
6. **GC old DBs, reference-aware** (§6.5): a split leaves the parent's SSTs referenced by both children until they compact. Don't delete eagerly; expect the transient storage bump from §14.2.

### 14.4 Decision

| Approach | Reshard cost | When |
|---|---|---|
| **Fine-fixed physical shards; bucket = logical grouping (§14.1)** | **~zero** (re-map like rescale) | ✅ **Default. Set physical granularity fine once; never physically reshard.** |
| Coarse physical shards; physical reshard later (§14.3) | offline: savepoint -> clone/scan-copy -> restore -> GC | only if granularity was set wrong; windowed, real work |

### 14.5 Verification provenance
`KeyRange` fields: `bindings/uniffi/src/types.rs`. Projection on `CloneSourceSpec`: binding types + docs.rs. Shallow clone references full parent SSTs: clones design doc. No native split/merge: README feature list.

---

## 15. Gap Analysis: SlateDB vs the RocksDB State Backend

No single engine feature is missing for a drop-in RocksDB replacement. The primary blocker is a **latency/execution-model mismatch** rather than an absent capability. Most of "what's missing" is the Flink integration layer. §15.5 revisits for a 2.0+-only target, where the execution-model blocker largely dissolves.

### 15.1 What Flink's RocksDB backend relies on, vs SlateDB

| # | RocksDB capability Flink uses | SlateDB status | Blocking? |
|---|---|---|---|
| **1** | **Synchronous µs point reads**: `ValueState.value()` returns immediately | ❌ reads are **ms-scale remote** | **THE blocker on 1.20** (§15.2). On **2.0+** the SPI is batch-async and this stops being structural (§15.5) |
| **2** | **Range delete** (`deleteRange`): clears MapState / window / namespace state **and** clips key groups on rescale | ❌ **absent**, single-key delete only ("under development") | **Low–Medium** (downgraded, §15.5): ForSt's *own* async `MapState.clear()` also scan-then-deletes rather than using `deleteRange`, and rescale clipping is covered by `projectionRange` (§16.17). Cost is throughput on wide clears, not capability (§5.5) |
| **3** | **Compaction filter** for background TTL state cleanup | ⚠️ exists in the Rust engine (`CompactionFilter`/`CompactionFilterSupplier`, RFC 0017; built-in TTL filter RFC 0003) but **NOT exposed in the Java/UniFFI binding** (`DbBuilder` has no `with_compaction_filter_supplier`) | **High** for a binding-based backend |
| **4** | **SST ingest / bulk load** (`IngestExternalFile`): RocksDB rescale ingests + clips | ❌ absent -> scan-copy; `clone` mitigates base adoption (§6.4) | Medium |
| **5** | **Column families**: Flink uses one CF per state descriptor | ❌ none -> multiplex via `stateId` key prefix (§6.1) | Low (clean workaround) |
| 6 | Prefix/range iteration (MapState, key enumeration) | ✅ `scan` / `scan_prefix` | not a gap |
| 7 | Merge operator | ✅ `merge` (in binding) | not a gap |
| 8 | Atomic write batch / snapshots / txns | ✅ `write(WriteBatch)`, `snapshot`, `begin` | not a gap |

### 15.2 Why #1 is not a SlateDB feature gap

Flink's state-backend contract is synchronous. A sync API over ms-scale remote reads blocks the task thread, giving unusable throughput. The fix is Flink's **async state framework** (`StateFuture`, `enableAsyncState()`), which exists only in Flink 2.0+ and is what ForSt plugs into. The missing piece is integration, not an engine feature.

### 15.3 Precise answer

Assuming Flink 2.0+ async state framework, the SlateDB engine gaps:
1. **`deleteRange`** — downgraded. ForSt's own `MapState.clear()` also scan-then-deletes; rescale clipping is covered by `projectionRange` (§16.17). Gap costs **throughput on wide clears**, not capability.
2. **TTL is weaker than it looks (§18.6, verified by running).** `putWithOptions(PutOptions{ttl})` is bound, but SlateDB TTL does NOT filter on read — a `get` after expiry still returns the value. Expiry happens only during compaction merge. Not a substitute for Flink State TTL. Also wall-clock only, `clock` not injectable. Arbitrary custom compaction filters (RFC 0017) are unbound and compiled off.
3. *(nice-to-have)* Column families (prefix multiplexing works, §6.1) and SST-ingest (clone + scan-copy works, §6.4).

**Meta-answer:** the bulk of "what's missing" is the Flink integration layer. On **1.20** a drop-in replacement is not achievable; use hybrid tiering (§13). **On 2.0+ see §15.5.**

### 15.4 Verification provenance
Compaction filter in Rust but not binding: RFC 0017/0003, `builder.rs`. Range delete absent: §5. Async state Flink 2.0+ only: §0.

### 15.5 If you target Flink 2.0+ only

Read from Flink 2.3.0 sources and the full ForSt implementation (108 files, 23,934 lines). Dropping 1.20 changes the shape of the work: the interface shrinks, the hard part concentrates in one method, and that method is batch-shaped in the way §16.14 measured as fast.

Smaller interface. `AsyncKeyedStateBackend<K>` has ten methods; `ForStKeyedStateBackend` satisfies it in 665 lines. Gone vs. 1.20: `getKeys`, `getKeysAndNamespaces`, `numKeyValueStateEntries`, `savepoint()`, `setCurrentKey`/`InternalKeyContext`. Flink supplies the state implementations (`state/v2/Abstract{Value,List,Map,...}State`); they just call `handleRequest(TYPE, payload)`.

The real work is `createStateExecutor()`, and it is a batch contract. `StateExecutor` is one line, extending `AsyncExecutor<StateRequest>`:

```java
CompletableFuture<Void> executeBatchRequests(AsyncRequestContainer<REQUEST> container);
AsyncRequestContainer<REQUEST> createRequestContainer();
void executeRequestSync(REQUEST asyncRequest);
boolean fullyLoaded();
void shutdown();
```

`ExecutionOptions` defaults: `execution.async-state.active-buffer-size` = **1000**, `total-buffer-size` = **6000**, `active-buffer-timeout` = **1000 ms**. The framework hands you up to a thousand state accesses per call, with six thousand records in flight.

That is the access pattern §16.14 benchmarked as the fast one: serial `await(get)` = 43.9 µs/op (23k/s) vs 256 gets in flight = 10.3 µs/op (97k/s). SlateDB has no `multiGet` (§5.2), so where ForSt calls `db.multiGetAsList` you fire N `CompletableFuture` gets and `allOf` them, which *is* the pipelined column. **§15.2's "THE blocker" stops being a structural mismatch on 2.0+ and becomes a throughput number you tune** with buffer size and read parallelism. ForSt's whole request/executor layer is 3,214 lines (`ForStStateExecutor` 262, `ForStStateRequestClassifier` 175, ten `ForStDB*Request` classes, multi-get / iterate / write-batch operations, five state classes, two iterators) — the honest size of the piece you cannot avoid writing.

Two more 1.20-era line items shrink.
- *Timers can start on the heap.* `HeapPriorityQueuesManager` skips `ForStDBCachingPriorityQueueSet` (527 lines). ForSt's own default is `ForStDB`, so heap timers are a v1 simplification with a memory cost.
- *SlateDB already owns what ForSt's `fs/` package provides.* That package is 4,241 lines of local-disk caching. SlateDB gives you block cache + disk cache natively. Another 2,832 lines of ForSt is metrics/options plumbing, covered by `DefaultMetricsRecorder` (§19).

Size estimate. ForSt 23,934 minus `sync/` (4,925), `fs/` (4,241), metrics/options (2,832) = ~11,900 for async core + snapshot/restore. Snapshot/restore replaces ForSt's 4,020 lines with `flushWithOptions(MEM_TABLE)` + `createDetachedCheckpoint` + clone (verified §16.6/§16.18/§16.19). Estimate **6-9k lines**, vs cobble-flink's 12,188.

**What 2.0+ does NOT fix:**
1. **Async state covers only rewritten operators.** DataStream: `AsyncKeyedProcessOperator`, `AsyncStreamFlatMap`, `AsyncWindowOperator`, `AsyncEvictingWindowOperator`, `co/` joins. SQL: partial (group agg, streaming/window join, window agg), gated on `table.exec.async-state.enabled`. Everything else falls through to `AsyncKeyedStateBackendAdaptor` (synchronous).
2. **`createKeyedStateBackend` is still abstract.** Throw from yours in v1: async operators work, everything else fails at startup. Defensible scope.
3. **22 `StateRequestType` cases to service.** Iterator types need `DbIterator` bridged to Flink's `StateIterator` async-loading contract.
4. **`executeRequestSync` still has to work** — sync points route through it, so a blocking path is required.
5. **Unchanged from §15.3:** JDK 22+ floor; TTL is compaction-lazy (§18.6); `await_durable` costs ~1 ms/write until batched; `NATIVE` savepoints only; §18.1 conditional-PUT gate still open.

**Bottom line for 2.0+:** what remains is a request/executor layer of a few thousand lines plus checkpoint/clone wiring already proven in §16, scoped to DataStream jobs on async-capable operators.

#### 15.5a Verification provenance (§15.5)
All from `flink-runtime` 2.3.0 + ForSt 2.3.0 sources: `AsyncKeyedStateBackend.java`, `asyncprocessing/` package, `ExecutionOptions.java` (buffer defaults), `javap -c` on `flink-runtime-2.3.0.jar` (adaptor fallback, `supportsAsyncKeyedStateBackend` default), async operator inventory via directory listing. ForSt `MapState.clear()` scan-then-delete: `ForStDBBunchPutRequest.process`; sole `deleteRange`: `ForStIncrementalCheckpointUtils.deleteRangeData`. Line counts: `wc -l` over ForSt sources. Cobble: `CobbleMapState.clearState`, 12,188 lines total.

### 15.6 Disk layout across ForSt / Cobble / SlateDB, and what it does to recovery

All three disaggregated-state engines side by side. Where each keeps its bytes decides the cost of restore, scale-down, scale-up, and checkpointing.

#### 15.6.1 Where the bytes live

| | **ForSt 2.3.0** | **Cobble** | **SlateDB 0.14.1** |
|---|---|---|---|
| Primary data location | `state.backend.forst.primary-dir`, default `"checkpoint-dir"` | volumes tagged `PRIMARY_DATA_PRIORITY_{HIGH,MEDIUM,LOW}` | object store, always |
| Can primary be local? | ✅ `"local-dir"`; also `sync.enforce-local` defaults **true** for sync operators | ✅ `localdir.primary-high-priority` (default `false`) | ❌ **no local-primary mode exists** |
| Local cache default | needs `cache.size-based-limit` (default 0) **or** `cache.reserve-size` (default **256 MB**) -> effectively **ON** | `CACHE`-kind volume; `block_cache_hybrid_enabled` **false** | **OFF** (`object_store_cache_options.root_folder = None`) |
| Cache granularity | **whole SST file** (`FileBasedCache` is "a file-granularity LRU cache") | foyer hybrid, block-level | 4 MiB SST parts |
| Cache cap when on | leave-N-free (`reserve-size`) and/or a hard byte cap | `block_cache_hybrid_disk_size` (defaults to the in-memory cache size); optional `volume.size_limit` | `max_cache_size_bytes` = **16 GiB per DB** |
| Compression default | **Snappy** all levels (`compression.per.level`) | **L0/L1 none, L2+ Lz4** (`sst_compression_by_level`) | **None** (§16.22) |
| Other local files with remote primary | RocksDB LOG/OPTIONS/CURRENT + `db_log_dir` | manifest/meta unless pointed at the checkpoint volume | none (§9A) |

Two opposite defaults. ForSt's cache is on out of the box, growing until 256 MB free remains. SlateDB writes zero local bytes unless you set `root_folder` (16 GiB per-DB default cap, §9A). ForSt skips its cache when the cache dir and primary path share a filesystem; the 256 MB reserve applies only to the disaggregated configuration.

#### 15.6.2 Restore cost = how many bytes must move first

**SlateDB:** manifest write only. Clone is shallow; restore time is roughly independent of state size (verified §16.18, §16.19). The cost moves to the first reads.

**ForSt:** either free or a full download, depending on path. In-job failover reuses files (link, no bytes). A savepoint under a new job ID falls to `CopyDataTransferStrategy` and downloads everything. Same bytes, same cluster, an order of magnitude apart.

**Cobble:** fast path only on exact match (`keyGroupRange.equals(source.keyGroupRange)`), adopting the old DB in place. Everything else goes to `restoreRescaledDb`.

#### 15.6.3 Scale-down: who rewrites the bytes

**ForSt:** every scale-in takes the merge path. With the default `use-ingest-db-restore-mode = false`, this opens a temp RocksDB per extra handle and rewrites rows one by one into the base DB. P=8 to 1 materializes 8 shards and rewrites 7 of them, decompressing and recompressing each (Snappy default). Temp DBs go to remote storage in the disaggregated setup. Ingest mode (`setMoveFiles(true)`) helps but still materializes all bytes for range checking.

**Cobble:** defers the copy. Nothing on the critical path is size-dependent. `addRestoreSourceVolumes` adds one `READONLY` volume per source directory, so a P=64 to 1 downscale registers up to 64 volumes. Promotion copies bytes into the writable primary asynchronously, competing with live traffic.

**SlateDB:** reshards on the manifest. A downscale is a union clone; `external_dbs` is deduped by `(path, source_checkpoint_id)`. P=4 to 1 verified in §16.18. No bytes move. The sharpest contrast against ForSt's per-row rewrite.

SlateDB downscale costs: the union runs synchronously in `initializeState` and grows with source count. Read amplification lands on the smaller topology until compaction rewrites. Object-store footprint does not drop: sources stay pinned through `external_dbs`, and physical deletion waits on the 900s compactor pin (§16.13).

#### 15.6.4 Scale-up: fan-out, and what clipping leaves behind

**ForSt:** scale-out lands in the single-handle branch only when a new range nests inside exactly one old range (often not the case). Transfer fans out: on P 2 to 16, each of 8 new subtasks fetches the full old handle before clipping. Aggregate bytes ~= state x (newP/oldP). Clipping does not reclaim space (`use-delete-files-in-range` defaults false), so after P 2 to 16 that is ~8x the primary footprint until compaction. Whether this is free depends on how Flink rescales: adaptive-scheduler (same job ID) links files; savepoint+resubmit (new job ID) downloads everything.

**Cobble:** treats both directions identically via `restoreRescaledDb`. Fan-out reappears in deferred promotion: several new subtasks each promote their own slice from shared `READONLY` source volumes, in the background.

**SlateDB:** projection was built for this. §16.9 verified clone+projection with zero scan-copy. No tombstone bloat; readable data is already bounded to the range. Object-store footprint stays near 1x (shared SSTs via `external_dbs`). The cost is lineage: parent stays pinned until compaction collapses clone chains (§6.5, §8).

| P 2 to 16 | bytes on restore path | primary footprint after | deferred work |
|---|---|---|---|
| ForSt, cross-job | ~8× state (fan-out download) | ~8× until compaction | compaction to drop tombstoned ranges |
| ForSt, same-job adaptive | ~0 (file link) | ~8× until compaction | same |
| Cobble | ~0 | 1× -> grows to ~8× as promotion runs | async promotion of 16 slices |
| SlateDB | ~0 | ~1× (shared SSTs via `external_dbs`) | compaction to collapse clone chain |

#### 15.6.5 Checkpointing: what each engine actually writes

**ForSt** with default primary-dir: checkpoint copies nothing. Sync phase flushes the memtable and holds a file-deletion lock until cleanup. Primary storage grows transiently. The async phase uses `ReusableDataTransferStrategy` when DB and checkpoint share a filesystem (the default), calling `giveUpOwnership` instead of copying bytes. This is the strongest argument for ForSt's disaggregated mode: SSTs already sit in the checkpoint filesystem.

Point primary at local disk and you get `CopyDataTransferStrategy`: uploads every new SST since last snapshot. Two cases degenerate to a full upload: savepoints (`NO_SHARING`, §15.6.6) and the first checkpoint after a rescale (empty upload history). Free under the reuse strategy, a full re-upload with a local primary.

**Cobble** reports metadata-only handles. `startAsyncSnapshot()` returns immediately, no flush on the task thread. File lifetime belongs to Cobble via retain/expire. A missed abort or subsume notification leaks state Flink cannot see.

**SlateDB** checkpoint is a manifest pin. Cost is `flushWithOptions(MemTable)` + `createDetachedCheckpoint` (two S3 round-trips in the synchronous barrier path, §18.5). Flink-visible checkpoint size is a handful of bytes. Zero local disk, no deletion lock. No incremental-vs-full distinction, so a post-rescale checkpoint costs the same as any other.

Lifecycle is the exposed part (§18.2, rated High). The detached checkpoint must outlive the referencing Flink checkpoint via `lifetime=None` or `refreshCheckpoint`. Old ones need explicit `deleteCheckpoint`. Nothing in the binding does this for you.

| | sync phase | bytes uploaded per checkpoint | file ownership | transient space |
|---|---|---|---|---|
| ForSt, primary = checkpoint-dir | memtable flush + deletion lock | ~0 (link + `giveUpOwnership`) | transferred to JM | deletion lock blocks obsolete-file cleanup |
| ForSt, primary = local-dir | same | new SSTs since last snapshot; **full** on savepoint or first post-rescale | JM, via shared registry | same, plus upload staging |
| Cobble | `startAsyncSnapshot`, non-blocking | metadata blob only | **Cobble's**, via retain/expire; JM sees no files | retained snapshots pin volume files |
| SlateDB | `flushWithOptions(MemTable)` + `createDetachedCheckpoint`, both S3 round-trips | new L0 SSTs from the flush; handle is a cp id | SlateDB's, via detached-cp lifetime | none locally; ~900s GC lag remotely |

Across rescale and checkpointing the three engines place their cost in three different places. ForSt puts it on the restore and checkpoint paths, where metrics show it. Cobble defers it to background promotion and to its own snapshot lifecycle. SlateDB moves nearly all of it to compaction and lineage management, which nothing in the Java binding schedules for you.

#### 15.6.6 Savepoints: the one operation where ForSt is the expensive engine

**ForSt:** `NO_SHARING` kills both cheap paths. The zero-copy disaggregated checkpoint becomes a full SST copy, streamed in 64 KB chunks, 4 files at a time. Scope drops to `EXCLUSIVE`, so the next incremental checkpoint has no history. Also: native only; canonical throws.

**Cobble:** copies nothing, reads everything. Supports both formats. Canonical: full scan into uncompressed rows. Native: same metadata-only handle as a checkpoint, pointing into Cobble's volumes. Do not treat native as portable (`supportsNoClaimRestoreMode() = false`).

**SlateDB:** cannot tell a savepoint from a checkpoint. Both are flush + `createDetachedCheckpoint`. Cheap to take, expensive to keep: a retained savepoint pins every SST it references (§18.2, rated High). ForSt is the mirror image: expensive to produce, self-contained once produced.

| | disk during savepoint | bytes written | portable artifact? |
|---|---|---|---|
| ForSt | none locally with a remote primary; full state read and rewritten through the TM | every live SST, `EXCLUSIVE` scope, no reuse history recorded | native only; canonical throws |
| Cobble, canonical | retained snapshot pins volume files; no copy, no second DB | full state as canonical rows, uncompressed | yes, Flink's own format |
| Cobble, native | same pin | metadata blob only | no; points into Cobble's volumes, Cobble owns lifetime |
| SlateDB | none | flushed L0 SSTs plus a manifest entry | no; a checkpoint id whose pin must outlive the savepoint |

#### 15.6.7 After a failover, ForSt starts with an empty file cache

ForSt's cache dir embeds `attempt_<N>`, so a restarted attempt gets a fresh directory and an empty cache. The cache is write-through only ("only newly generated SSTs are written to the cache"), so post-failover reads go to remote storage. A hard TM crash leaks orphan attempt directories.

SlateDB's `root_folder` can be a stable path that outlives restarts; `scan_interval` rebuilds the evictor map from whatever is on disk. **Unverified:** whether cached parts stay valid for a cloned DB. Test before counting on a warm-cache restore.

#### 15.6.8 Compression governs cold-restore fetch volume

SlateDB ships `compression_codec = null` (§16.22), so cold reads fetch uncompressed blocks: 10.24x more bytes than Zstd. ForSt defaults to Snappy, Cobble to Lz4 from L2. One line fixes it: `settings.set("compression_codec", "\"Zstd\"")` — the cheapest recovery-latency win available.

Nothing pre-populates caches after a clone. The clone inherits SSTs this handle never wrote, and its cache scope is fresh (§9.1c), so `Db.warmSst` aside, each first block read after restore pays an S3 round-trip.

#### 15.6.9 Writer safety during the recovery window

**SlateDB** fences: a fenced subtask gets `Error.Closed{reason=Fenced}` on its next call (§18.9). Safe-by-default against a zombie TM.

**Cobble** disables fencing (`governanceMode = NOOP`), relying entirely on Flink not double-assigning a key-group range. In the window where a recovery races a zombie TM, SlateDB detects it and Cobble does not.

#### 15.6.10 Verification provenance (§15.6)
All ForSt references are from ForSt 2.3.0 sources: `ForStStateBackend`, `ForStOptions`, `ForStFlinkFileSystem`, `DataTransferStrategyBuilder`, `ForStIncrementalRestoreOperation`, `ForStIncrementalCheckpointUtils`, `ForStNativeFullSnapshotStrategy`, `ForStIncrementalSnapshotStrategy`, `ForStConfigurableOptions`. Cobble references from `cobble-state` module: `CobbleKeyedStateBackendBuilder`, `CobbleSnapshotStrategy`, `CobbleStateBackend`, `CobbleFlinkConfigMapper`, `CobblePathUtils`. SlateDB side: §5.3, §6.3/§16.6/§16.7, §6.5/§8, §9.1c, §9A, §16.9, §16.13, §16.17-§16.22, §18.2, §18.5, §18.9.

### 15.7 Implementation plan: a SlateDB `AsyncKeyedStateBackend`

§15.5 sized the work. This is the build order. Target Flink 2.0+ async SPI only. Phase numbering is dependency order.

**Scope:** DataStream jobs on async-capable operators, plus partial SQL (group agg, streaming/window join, window agg, gated on `table.exec.async-state.enabled`). Everything else falls through to synchronous access. `NATIVE` savepoints only.

**Phase 0, module.** New Maven module, JDK 22+ for the SlateDB FFM floor (§16.3, §17). Flink 2.3.0 compiles to class version 55, so a JDK 22 `--release 22` build reads it fine; the constraint runs one way only.

**Phase 1, backend and registration.** `SlateDbStateBackend implements ConfigurableStateBackend`. `supportsAsyncKeyedStateBackend() = true`. `createKeyedStateBackend` throws in v1. Registration via `StateBackendFactory` + reflection on `state.backend.type`. ~600 lines (ForSt: 996, mostly RocksDB options).

**Phase 2, key encoding and the state registry.** One SlateDB per subtask. Key prefix = big-endian key-group + state id + serialized key + namespace (§6.1). Use `CompositeKeySerializationUtils`. Big-endian is load-bearing: it makes key-group ranges contiguous byte ranges for `withProjectionRange` (§18.3). ~500 lines.

**Phase 3, state classes.** Subclass Flink's `Abstract{Value,List,Map,Reducing,Aggregating}State` with a `SlateDbInnerTable` analog (ForSt shape: 1,082 lines). TTL wrinkle: §18.6 proved expiry is compaction-lazy, so these classes check expiry themselves.

**Phase 4, the `StateExecutor`.** The load-bearing piece. Classifier sorts 22 `StateRequestType` cases into get/put/iterate buckets. No `multiGet`, so fire N `CompletableFuture` gets and `allOf` them (§16.14: 10.3 us/op at 256 in flight). Writes coalesce into one `WriteBatch` with `await_durable = false`. `executeRequestSync` blocks on the future; it will be slow. ForSt: 3,214 lines; estimate 1,200-1,500 without multi-get and RocksDB options.

**Phase 5, iterators.** Bridge `DbIterator` onto Flink's `StateIterator` async-loading contract. `MapState.clear()` = `scanPrefix` + `WriteBatch.delete` per key (same as ForSt). ~600 lines, fiddliest part.

**Phase 6, timers on the heap.** `HeapPriorityQueueSetFactory`, explicitly permitted by the javadoc. Skips 527 lines of `ForStDBCachingPriorityQueueSet`. A v1 simplification with a memory cost.

**Phase 7, snapshot and restore.** Already proven end-to-end (§16.6, §16.18, §16.19). `flushWithOptions(MemTable)` + `createDetachedCheckpoint`, restore via `CloneBuilder.withSource` + `withProjectionRange`. `NATIVE` savepoints only. Two things to fix: synchronous union in `initializeState`, and §18.5's checkpoint-timeout concern.

**Phase 8, the lifecycle daemon.** Not optional. Manage detached-checkpoint lifetime (§18.2), `deleteCheckpoint` superseded ones, periodic full compaction to collapse clone chains (§6.5, §8). Fencing (§18.9) is the one thing that helps: a fenced subtask fails the task, and Flink clone-restores.

**Phase 9, metrics, config, tests.** `DefaultMetricsRecorder` (§19). Ship `compression_codec = "Zstd"` as the default (§16.22). The 20 e2e mains become the regression suite.

| phase | ForSt's equivalent | estimate |
|---|---|---|
| 1 backend + factory | 996 + 34 | 600 |
| 2 key encoding + registry | 479 + 125 | 500 |
| 3 five state classes | 1,082 | 1,000 |
| 4 StateExecutor + classifier + requests | 3,214 | 1,200-1,500 |
| 5 iterators | 305 + iterator classes | 600 |
| 6 heap timers | 527, skipped | 150 |
| 7 snapshot / restore / clone | 4,020 | 800 |
| 8 lifecycle daemon | none | 400 |
| 9 metrics + config | 2,832 | 300 |

Total 5,550-5,850, inside §15.5's 6-9k range and under cobble-flink's 12,188 for the 1.20 sync route. Phases 1-4 are the walking skeleton: a `ValueState`-only backend that checkpoints and restores. Aim there first, because it either hits the throughput §16.14 predicts or it does not, and everything after phase 4 is volume rather than risk.

Open risks going in. The §18.1 conditional-PUT gate is unresolved, which matters for compare-and-set state. Arbitrary compaction filters (RFC 0017) are unbound and compiled off in the shipped JAR, so background TTL cleanup stays lazy no matter what phase 3 does. And `executeRequestSync` over ms-scale remote reads has no good answer; it is the fallback path and it will be visibly slow whenever something triggers it.

#### 15.7a Phase 1, done and measured

Phase 1 is written and runs. Module `flink-slatedb-backend/`, 360 lines + 167 test. JDK 25 against Flink 2.3.0, class-file version 67. `SlateDbStateBackendLoadTest` runs `StateBackendLoader.loadStateBackendFromConfig` and passes 17 checks:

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
| `configure()` does not mutate the original | pass |
| `createKeyedStateBackend` | throws `UnsupportedOperationException` |

Three defaults differ from SlateDB's own: compression on (§16.22), checkpoint lifetime unbounded (§18.2), reads 256 in flight (§16.14). `configure()` is a copy-constructor (the backend is `Serializable`, shipped to every TM). Two config values are rejected at `configure()` time: `max-in-flight-reads` below 1, and `timers.heap = false`.

#### 15.7c Phases 2-7, done and running: a real job checkpoints and restores

The walking skeleton works. 2,070 lines across twelve files + 411 test. A Flink job on MiniCluster keeps keyed state in SlateDB, checkpoints, gets cancelled, and restores with counters intact. Eight consecutive runs, six checks each:

| check | result |
|---|---|
| every key counted from 1 with no gaps | `[1..71, 1..72, 1..71]` |
| one SlateDB database per subtask | 2 manifest directories, key groups 0-63 and 64-127 |
| checkpoint metadata written, JobManager accepted the handle | `chk-4` |
| every keyed handle reads back as a SlateDB pointer | 2 of 2 |
| handles are pointers, not copies | largest 200 bytes |
| restored job continued the counters | `[72..134, 73..134, 72..134]` |

Counters resuming at 72 is the whole point. A restore that dropped state would count from 1.

Handle design: forced by a closed type set. `MetadataV2V3SerializerBase` assigns byte tags to a fixed list of handle types. A bespoke `KeyedStateHandle` dies on the JobManager. What works: serialize the pointer into a `ByteStreamStateHandle` wrapped in a `KeyGroupsStateHandle`. 199-200 bytes on disk.

Restore is a clone. `SlateDbResource.open` reads the pointer, opens a short-lived `Admin` against the source path, and clones with `KeyRange` projection. Both subtasks restored their halves and counts continued.

Flush-then-pin order is not interchangeable. Pinning first gives a checkpoint missing the newest writes (§16.2's bug through a different door).

`RecoveryClaimMode.CLAIM` is required. In `NO_CLAIM` mode, every checkpoint after restore fails with `IllegalStateException` because the backend refuses forced full snapshots. The job runs but never checkpoints. Set `execution.state-recovery.claim-mode: CLAIM`. The cause is real: restore depends on a checkpoint the previous job pinned.

Two shutdown races found. (1) `StateExecutor.shutdown()` returned without draining active batches. Now drains with a 10s ceiling. (2) `snapshot()` on the task thread raced with the Canceler closing the resource. Now synchronized. On a cancelled job both were cosmetic; on a graceful stop the first one dropped writes.

What is not built. `MAP`, `REDUCING`, `AGGREGATING` throw. Iteration fails. Rescale with >1 handle throws. State id map needs checkpointing. TTL rejected. Timers on heap. No lifecycle daemon.

This test proves correctness, not throughput. Three keys at 200 records/s says nothing about whether §16.14's numbers survive real batch sizes.

#### 15.7b Verification provenance (§15.7)
SPI shapes: `javap` on `flink-runtime-2.3.0.jar` (`StateBackend`, `AsyncKeyedStateBackend`, `AsyncExecutor`, `StateRequestType` 23 constants, etc.). ForSt shape: `ForStStateBackend`, `ForStKeyedStateBackend`, `ForStInnerTable`, `ForStStateRequestClassifier`, `ForStStateExecutor`. SlateDB binding: `javap` on `slatedb-uniffi-0.14.1.jar` (`DbInterface` 25 methods, `AdminInterface`, `CloneBuilder`, `CheckpointOptions`, `CloneSourceSpec`, `KeyRange`, etc.). Phase 1 code: `flink-slatedb-backend/` in this repo. Phases 2-7 code: `SlateDbKeyedStateBackend`, `SlateDbStateExecutor`, `SlateDbResource`, etc. + `SlateDbBackendJobTest`. Handle type set: `MetadataV2V3SerializerBase`. `NO_CLAIM` failure and shutdown races: observed at runtime, not readings.

---

## 16. Empirical Verification (runnable PoC)

Everything above §16 was verified by reading source. This section records what was verified by running code against `io.slatedb:slatedb-uniffi:0.14.1` and real Flink (1.20.1, 2.3.0) on MiniClusters. Running surfaced findings source-reading missed: §16.2 (silent data loss), §16.3 (JDK 25 works), §16.13 (15-min GC lag).

### 16.1 Results
| Module | What ran | Result |
|---|---|---|
| `flink-1.20-poc` | Flink 1.20.1 MiniCluster: §3 KeyGroupRange reconstruction, §0 `open(Configuration)` + deprecated getters, §13.5 ownership partition | ✅ ALL PASS |
| `flink-2.3-poc` | Flink 2.3.0 MiniCluster: §0 `open(OpenContext)`, getTaskInfo()-only, §0/§15.2 `enableAsyncState()` exists + enforced | ✅ ALL PASS |
| `slatedb-verify` | Real SlateDB 0.14.1 native lib (JDK 25): §12.8 clone-restore exactly-once | ✅ ALL PASS |
| **`flink-slatedb-e2e`** | **THE composition: a real Flink `KeyedProcessFunction` (MiniCluster) using SlateDB as per-key state, ONE JVM (JDK 25): §6.1 key-group keys + §6.2 per-key RMW + §6.3 memtable-flush checkpoint + §6.6 clone-restore exactly-once** | ✅ **ALL PASS** |

§16.6, the e2e result (central thesis verified). Stream `[a,a,b,__BARRIER__,a,c]` through a real keyed operator: pre-barrier SlateDB state `{a=2,b=1}`; on the barrier the operator did memtable-flush + `createDetachedCheckpoint`; post-barrier writes `a->3,c=1` made durable; **restore via clone-from-checkpoint yielded exactly `{a=2,b=1}`** (`a=2 not 3`, `c` absent), so post-barrier writes were discarded, **exactly-once confirmed end-to-end**. This is §6.1+§6.2+§6.3+§6.6 verified *composed*, not just in isolation (closes the §16.5 gap).

### 16.2 FINDING (silent-data-loss bug): `flush()` is insufficient before a checkpoint
`Db.flush()` with WAL enabled is `FlushType::Wal` (WAL only), which does NOT advance the manifest.
A checkpoint pins the *manifest*; the manifest only advances on a **memtable->L0** flush. Verified empirically:
after `put` + `flush()` + `createDetachedCheckpoint()`, a checkpoint-pinned reader saw the key **NEVER**
(across 20 checkpoints over 5s). Source-confirmed in `db.rs:1735` (WAL flush type). **Fix:**
`flushWithOptions(FlushType.MEM_TABLE)` before checkpointing, after which all clone-restore checks pass
(clone excludes post-checkpoint writes AND retains pre-checkpoint data). §6.3 and §13.3 code updated.
**Impact if missed:** every Flink checkpoint would pin an empty/stale SlateDB manifest, i.e. silent state loss on restore.

### 16.3 FINDING (correction to earlier "showstopper"): Flink runs on JDK 22+
The Java-version conflict (SlateDB needs Java 22+ FFM; Flink officially supports ≤17/21) is **real but
surmountable**. **⭐ Verified 2026-07: EVERY test in this PoC runs green on JDK 25**, not just the FFM ones.
The full sweep on **Temurin 25.0.3**: `flink-1.20-poc` (Flink 1.20.1) ✅, `flink-2.3-poc` (Flink 2.3.0, incl.
async-state runtime enforcement) ✅, `slatedb-verify` ✅, and all 15 `flink-slatedb-e2e` mains ✅ (clone-restore,
real recovery, rescale, **savepoint->rescale fusion §16.18**, hybrid tiering, P=4 parallel, compaction, TTL,
merge/split, fencing, serde, read-your-writes). Both Flink versions compile *and* run on JDK 25 with
`--add-opens java.base/{util,lang,time,util.concurrent}=ALL-UNNAMED`, and SlateDB's FFM native lib loads on the
same JVM. So **in-process SlateDB + Flink IS possible**: run the whole cluster on JDK 22+.
**Caveat (verified against upstream docs 2026-07):** JDK 25 is **officially unsupported** by Flink. The Flink
2.3.0 [Java compatibility page](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/java_compatibility/)
still lists **Java 17 (default/recommended)** and **Java 21 (experimental)** only, no Java 25. So this is
*empirically works* ≠ *supported*; validate under real load and pin your JVM. (Earlier drafts called the
version conflict a showstopper based on stock-image JVMs; corrected.)
Worth stating plainly, because it is easy to miss: **every JVM Flink officially supports is below SlateDB's
floor.** Flink 2.3.0 lists Java 17 (recommended) and Java 21 (experimental). SlateDB's shipped binding needs 22.
The JVMs the e2e tests actually pass on, 22 through 25, are all outside Flink's supported set. So the JDK choice
here is between a JVM Flink supports and a JVM SlateDB supports, and there is no version that is both.

**The floor is removable if you're hard-pinned below 22 (see §17):** the Kotlin/JNA binding runs SlateDB on
**JDK 11/17/21/25** (`slatedb-jna-j11`). §17.3a covers JDK 21 specifically, since the shipped FFM binding fails
there on class-file version and no JVM flag helps. *Given the JDK-25 result above, the FFM binding on JDK 22+ is
the recommended path; the JNA fork is for platforms that refuse JDK 22+.*

### 16.4 Confirmed empirically
- §12.8 clone-from-checkpoint excludes post-checkpoint writes AND retains pre-checkpoint data (exactly-once sound, given §16.2 memtable flush).
- §5 API shapes confirmed via `javap` on the real JAR: `CloneSourceSpec(String,String,KeyRange)` plain ctor (NOT `withCheckpoint` factory); `CheckpointCreateResult.id():String`; non-chainable void builder setters; `AdminBuilder.build()` sync; async ops return `CompletableFuture`.
- Native lib loading: the JAR bundles per-platform native libs but does NOT auto-extract; caller must place it on `java.library.path` (or `System.loadLibrary`). Documented in the PoC README.

### 16.5 What the PoC did NOT verify (still open)
- ~~End-to-end SlateDB embedded in a running Flink job~~ ✅ **DONE, §16.6 / `flink-slatedb-e2e`.**
- ~~Failure/recovery via real Flink checkpointing~~ ✅ **DONE, §16.8 / `FlinkSlateDbRecoveryE2E`.**
- ~~**Rescale** merge loop (§6.4)~~ ✅ **DONE, §16.9 / `SlateDbRescaleE2E`** (both downscale multi-source scan-copy and upscale projection-clip).
- ~~**§13 hybrid tiering** (RocksDB-hot + SlateDB-cold, demotion timers, write-cold-before-clear-hot)~~ ✅ **DONE, §16.10 / `FlinkHybridTieringE2E`.**
- §8 backpressure, §9/§9A memory & disk, and §7 compaction under load: no measurement.
- Operational §11 risks (S3 cost, tail latency, pre-1.0 format stability, failover fencing under concurrency): un-benchmarked.

### 16.8 Real Flink checkpoint + failure + recovery = exactly-once (`FlinkSlateDbRecoveryE2E`)
Real `env.enableCheckpointing(250)`, throttled replayable source, `CheckpointedFunction` storing SlateDB checkpoint id in union list state. Induced `RuntimeException` at record 30 after cp 2 completed. Source rewound to offset 20; operator cloned from the stored id. Replay of records 20-60: **every key counted exactly 10** (exactly-once confirmed).

Two bugs surfaced by running: (1) §16.2 `flush()` != manifest-commit; (2) `fromData` emits instantly, so a throttled offset-checkpointed source is required.

**Conclusion:** SlateDB can serve as exactly-once Flink keyed state at parallelism 1.

### 16.9 RESCALE: the §6.4 clone + scan-copy merge, both directions (`SlateDbRescaleE2E`)
Exercises the §6.4 one-DB-per-subtask rescale merge with **real** SlateDB clone/projection/scan-copy, on the
handle list `(dbName, checkpointId, keyGroupRange)` Flink union list state carries across a parallelism change.
400 keys, maxParallelism=128. **DOWNSCALE 3->2** (each new range = union of old -> multi-source scan-copy):
`sub0[0,63]` cloned base `g3-sub0` (overlap 43) + scan-copied 49 from `g3-sub1`; `sub1[64,127]` base `g3-sub2` +
60 copied. **UPSCALE 2->4** (each new range = sub-range -> clone+projection clip, 0 scan-copy). Chained (upscale
ran on the downscaled generation -> clone-of-clone, §6.5). **All 5 invariants held both directions:** no foreign
keys, no duplicates, no loss (all 400), values intact, correct key-group ownership.

**Findings:**
- `withProjectionRange` physically clips (verified stronger than assumed). §6.4 assumed projection might only
  *logically* hide out-of-range key groups (lingering in shared SSTs), making logical-clip mandatory. Empirically,
  a full scan of a projection-cloned DB found **zero foreign keys**; projection genuinely bounds readable data.
- Chained rescale is correct: clone-of-clone across repeated rescales preserved the exact partition.
- Scope: this tests the *merge algorithm* with faithful inputs; it does NOT drive a full Flink
  savepoint->rescale->restore (that exercises Flink's savepoint machinery, not our merge). Parallelism-change
  redistribution of Flink operator state itself is standard Flink and separately reliable.

### 16.11 COMPACTION observed + no data loss (`SlateDbCompactionE2E`)
Forced many small L0 SSTs (`l0_sst_size_bytes=4096`, 20 memtable flushes) with an aggressive compactor
(`poll_interval="200ms"`), then polled the manifest. Observed **L0 peaked at 4 then drained to 0** while
`compacted` sorted runs grew to 4 (67KB), i.e. the embedded compactor merged L0->sorted-runs live. **All 2000
keys intact** afterward (no loss/corruption across compaction). Verifies §7 compaction runs and preserves data.
API finding: `Settings.set(key, valueJson)` takes **JSON values**: numbers bare (`"4096"`), durations as
quoted strings (`"\"200ms\""`), not JSON maps.

### 16.13 ⚡ GARBAGE COLLECTION: orphans are physically deleted, but ~15 min AFTER compaction (`SlateDbGcE2E` / `SlateDbGcLongE2E`)
A "found by running" correction to a design assumption. Compaction rewrites the manifest to drop old SSTs
but does **not** delete the files; a background GC does, gated by (a) `min_age`, (b) the compaction
low-watermark, and (c) *not referenced by the latest manifest or any live checkpoint*. I assumed a small
`min_age` would mean prompt deletion. **Wrong.** Setting `min_age=1s` and idling, GC deleted **nothing** for many
minutes. Instrumenting SlateDB's own DEBUG logs + reading the manifest showed why: on **every manifest commit
the compactor first writes an internal checkpoint with a hardcoded 900s (15-minute) expiry**
(`compactor_state_protocols.rs:250`, *"so that it's extremely unlikely for the gc to delete ssts out from
underneath the writer."*). That checkpoint pins the manifests referencing the just-compacted L0s, so condition
(c) stays false for ~15 min **regardless of `min_age`**.
- `SlateDbGcE2E` (fast, ~3 min): ✅ verifies the STATE that explains the delay, live: compaction orphaned
  files (**54 on disk vs 5–8 manifest-referenced**), the compactor auto-created **12 checkpoints with
  `lifetimeSecs=900`**, and GC conservatively **retained** the orphans within the window; 2000 keys intact.
- `SlateDbGcLongE2E` (~17 min): ✅ waits out the 900s expiry and observes the physical deletion: on-disk
  compacted files **15 -> 7 at t+900s -> 4 at t+930s** (11 SSTs deleted, logged), settling at the live set; all
  data intact. Deletion fires *exactly* at the checkpoint expiry, not before.
- **Implication for Flink:** steady-state disk holds live state **+ ~15 min of post-compaction orphans**; the
  900s window is **not tunable** from the Java binding (hardcoded; source has a TODO to make it configurable).
  It is safe/correct (deliberately conservative), just slower to reclaim than `min_age` suggests. Relevant to
  §9A disk sizing.

### 16.12 PARALLEL + SHARD-PER-BUCKET + shared cache (`FlinkShardPerBucketParallelE2E`), closing the P>1 gap
The gap the other tests missed: a REAL Flink job at **parallelism=4** using shard-per-bucket. 16 fixed shards
(each = 8 key groups, one SlateDB); each subtask opened the N/P=4 shards its KeyGroupRange owns; all shards on a
subtask **shared one `DbCache`** (§12.7). Verified: 4 subtasks ran, **16 SlateDB instances open concurrently**
in one JVM on the shared Tokio runtime; 800 keys each counted **exactly 3** (concurrent RMW correct, no
corruption); clean partition (no key in >1 shard); correct key-group->shard->subtask ownership (§13.5).
- §4/§4.1 shard-per-bucket at P>1: N/P instances per subtask, concurrent, exact. ✅
- §12.7 shared cache across instances: scope-id collision-safety confirmed LIVE under concurrent load
  (not just source-read), with exact values across 4 shards sharing one moka cache per subtask.
- This is the first test of parallelism > 1 with embedded SlateDB at all.

### 16.10 §13 HYBRID TIERING: RocksDB(hot) + SlateDB(cold) in a real operator (`FlinkHybridTieringE2E`)
Real Flink `KeyedProcessFunction` with hot state in Flink `ValueState` and cold state in SlateDB, event-time
driven. Verified trace: keys build hot (`cold-A hot=1,2`), **demote mid-stream** (timer fires: SlateDB
write-first then `hot.clear()`), **late re-touch promotes from SlateDB** (`hot=3` = cold 2 + 1), then re-demote.
Diagnostics **demotions=5, promotions=2** (both >0, so tiering was genuinely exercised). **Final `(hot∪cold,
hot-wins)` counts exact** for every key across demote->promote->re-demote cycles.
- §13.4 write-cold-before-clear-hot: held; no cross-tier loss.
- §13.4 hot-wins reads: promoted key served from hot after promotion.
- §13.7 demotion via explicit timer: the only mechanism (State TTL has no callback, §16); fired correctly.
- Timing lesson (again): `fromData` emits instantly so event-time timers only fire at close; needed a
  throttled source + `setAutoWatermarkInterval(20)` for mid-stream demotion. Real gotcha for event-time tiering.
- Scope: parallelism 1 (§13.5 cross-tier key-group alignment trivially satisfied); `close()` uses a
  test-harness side-map to apply hot-wins at end (real jobs drain hot->cold at stop/savepoint).

### 16.7 One more API finding (from running it)
`ObjectStore.resolve` **requires an empty path**: the store is the *root* (`file:///`, `s3://bucket`), and the DB path goes to the *builder* as the db-name. `resolve("file:///tmp/x")` fails with *"invalid object store path. provide path to builder instead."* Verified against the JAR. (So use `new DbBuilder(dbPath, ObjectStore.resolve(rootUri))`, not a path-bearing store URI.)

### 16.14 ⚡ MARSHALLING COST: serialization is cheap; async round-trip latency dominates (`SlateDbMarshalBench`)

Benchmarked on `memory:///` (all reads are cache hits, isolating FFI from storage). JDK 25, FFM binding, single-threaded, 20k ops after warmup:

| value size | serial GET (1 await at a time) | pipelined GET (256 in flight) | batched PUT (100/batch) |
|---|---|---|---|
| 16 B | 43.9 µs (23k/s) | **10.3 µs/op (97k/s)** | ~1020 µs/batch |
| 256 B | 49.5 µs (20k/s) | 12.5 µs/op (80k/s) | ~1022 µs |
| 1 KB | 53.7 µs (19k/s) | 13.9 µs/op (72k/s) | ~1021 µs |
| 4 KB | 58.8 µs (17k/s) | 14.2 µs/op (71k/s) | ~1030 µs |
| 16 KB | 63.3 µs (16k/s) | 14.2 µs/op (70k/s) | ~1021 µs |

Three findings:
1. **Copies are cheap.** 16 B to 16 KB adds only ~4 us/op (bulk `memcpy` via RustBuffer, not field-by-field).
2. **Per-call async round-trip dominates.** Serial `await(get)` = ~44-63 us; 256 in flight = ~10-14 us/op. The 3-4x gap is the fixed cost of driving a Rust future across the FFI.
3. **The ~1 ms/batch PUT is durability, not marshalling.** `await_durable = true` by default blocks until WAL flush. Batching 100 rows amortizes to ~10 us/row.

A cache-miss get is 1-10 ms (S3 GET), 100-200x the entire FFI cost. **Practical guidance:** pipeline or use `WriteBatch` to reach 70-97k/s. Don't do serial `await` per key (caps ~20k/s). Value size barely matters below multi-MB.

### 16.15 READ-YOUR-WRITES before any flush (`ReadYourWritesE2E`)

Verifies §6.2's pre-flush consistency. Ran on `memory:///` with no flush. All 8 checks passed: `get` after `put` sees latest value; RMW loop x500 ended at exactly 500; 2000 keys round-tripped; `scan` returned unflushed rows in order; `await_durable=false` is still immediately readable.

**Visibility != durability:** RYW comes from the memtable; `await_durable`/flush only govern crash-safety and what a separate reader/clone sees. Single-writer, single-instance scope (the Flink keyed-state model).

### 16.16 FLINK OBJECT SERIALIZATION into SlateDB (`FlinkSerdeSlateDbE2E`)

Verifies §6.1a: Flink `TypeSerializer` to store Java objects in SlateDB's `byte[]`. All 4 checks passed: single POJO round-trips; 1000 POJOs field-for-field after flush; object RMW x50. Two gotchas: (1) collection fields go through Kryo, so they must be mutable (`ArrayList`, not `List.of`); (2) POJOs not `record`s (Kryo/records break on JDK 16+). The serialization layer is Flink's own, unchanged.

### 16.17 DB SPLIT + MERGE via RFC-0004 projection & union (`SlateDbMergeSplitE2E`)

**How it works:** projection/union operate on the **manifest** (the metadata listing SSTs + their key ranges), not on the data. Both are *shallow*: no bytes move; the new DB references the parent's physical SSTs via `external_dbs` + a pinning checkpoint until a later compaction rewrites them.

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

- **Projection (split):** SSTs outside the range are dropped; straddling SSTs get a `visible_range` clip. The upscale primitive.
- **Union (merge):** combines non-overlapping + adjacent manifests, dedupes `external_dbs`, sets `last_l0_seq=max`. The downscale primitive. ⚠️ WAL must be flushed to L0 first.

Test: 600-key DB -> split via projection into two 300-key shards (✅ exact halves), -> union back (✅ all 600 keys correct, merged DB writable). `CloneBuilder.withSource` **accumulates** sources (repeated calls = union); `checkpoint=null` clones latest state. RFC preconditions enforced: non-overlapping, adjacent, WAL flushed. This is the clean §6.4 rescale path.

### 16.18 ⭐ REAL Flink savepoint, rescale, and restore FUSED with SlateDB projection/union (`FlinkRescaleSavepointE2E`)

Tests the SlateDB rescale algorithm **fused with actual Flink savepoint/rescale** on MiniCluster (Flink 1.20.1, JDK 25). Union list state carries `dbPath|slateCpId|kgLo|kgHi` across parallelism changes. On restore, each subtask unions overlapping old shards via `CloneBuilder.withSource` with projection.
- Run1 @ P=2, Run2 @ P=4 (upscale from sp1), Run3 @ P=1 (downscale from sp2).
- Every key counted **exactly 9** (3 runs x 3 rounds). **Exactly-once preserved across two rescales + two savepoints.**

Graduates §6.4 from "algorithm verified standalone" to **verified end-to-end in Flink**. Scope: single-JVM MiniCluster, `file:///`, synchronous union in `initializeState`.

### 16.19 ⭐ RESHARD FROM A RETAINED CHECKPOINT, savepoint NOT required (`FlinkRescaleCheckpointE2E`)

A savepoint is not required for resharding. Flink restores from a retained checkpoint at a new parallelism, and the SlateDB reshard is identical to the savepoint case.

Method: `RETAIN_ON_CANCELLATION` checkpoints, `cancelJob`, restore from `chk-N/_metadata` at new parallelism.
- Run1 @ P=2, Run2 @ P=4 (upscale from cp1), Run3 @ P=1 (downscale from cp2).
- Every key counted **exactly 9**. Exactly-once held across upscale + downscale from retained checkpoints.

**Practical takeaway:** for same-version parallelism changes, a retained checkpoint is sufficient and usually faster than a savepoint. Savepoints remain preferable for version-portable migrations. Scope: same as §16.18.

### 16.20 SHARED FOYER CACHE across instances, collision-safe (`SlateDbSharedFoyerCacheE2E`)

Proves shared **foyer** cache (the default) is collision-safe, matching §16.12's moka result. One `FoyerCache(64 MiB)` shared across 4 DBs, same key set with DB-specific values, cold + warm passes.
- No cross-contamination (`crossContaminated=0`). All reads correct (`wrong=0 missing=0`). ✅

The block cache namespaces by `CachedKey{scope_id, sst_id, block_id}` per-`Db`, so one pool safely serves all shards. Verified for both backends (moka §16.12, foyer §16.20).

### 16.21 LOCAL-DISK (object-store) CACHE directory from Java (`SlateDbDiskCacheE2E`)

Foyer's disk/hybrid tier is unbound in Java (§9.1b). The reachable local-SSD cache is the **object-store disk cache**:
```java
settings.set("object_store_cache_options.root_folder", "\"/mnt/ssd/slatedb-cache\"");
settings.set("object_store_cache_options.cache_puts", "true");
```
Test result: SlateDB materialized **768 cache files** under `root_folder`; all reads correct. ✅ Subject to §9A cautions (16 GiB per-DB default cap; set `max_cache_size_bytes` explicitly).

### 16.22 SST COMPRESSION on the object store: default OFF, self-describing, switchable (`SlateDbCompressionE2E`)

Four codecs compiled in (Snappy, Zlib, Lz4, Zstd); default is `None` (OFF). Set via JSON `Settings` with **PascalCase** names:
```java
settings.set("compression_codec", "\"Zstd\"");   // or "Snappy" / "Lz4" / "Zlib" — NOT lowercase
```
Results: Zstd shrank SST bytes **468,933 -> 45,780 (10.24×)** on repetitive data. ✅ Switching codecs is safe: each SST footer records its own codec, and the read path decompresses per-SST, never from the live setting. Mixed-codec DBs read correctly (0 mismatches). ✅ Caveat: a standalone compactor should match the writer's codec.

---

## 17. The Java-22 floor is a PACKAGING choice, not a SlateDB limit (`slatedb-jna-j11`)

> **⚠️ FALLBACK-ONLY (2026-07).** All e2e tests pass on JDK 25 with the stock FFM binding (§16.3). **Use the official FFM binding on JDK 22+.** This section is relevant **only if hard-pinned below JDK 22** — including **JDK 21** (current LTS), which the shipped binding cannot load at all (§17.3a).

The same native library runs on **JDK 11, 17, 21, and 25** through a regenerated JNA front-end. Proven by `slatedb-jna-j11` (real ops + checkpoint, all four JVMs green).

### 17.1 Where the floor comes from
The published `io.slatedb:slatedb-uniffi` is generated by `uniffi-bindgen-java`, emitting **FFM (Panama)** code — bytecode version **66** (Java 22), 40 classes using `java.lang.foreign.*`, zero JNA calls. The floor is JEP 454, inherited from the generator, not from the native lib.

### 17.2 The removal path: a Kotlin/JNA backend
The native lib exports a plain **C ABI** (441 symbols). UniFFI's **Kotlin** backend targets that ABI via **JNA** (Java 8+). Swap the generator, touch neither Rust nor the native lib:
```
uniffi-bindgen 0.31.1  generate --language kotlin --library libslatedb_uniffi.dylib
```
Output: `uniffi.slatedb.*` package, pure JNA, 167 `suspend` fns, no `java.lang.foreign`.

### 17.3 Verified by RUNNING

| JVM | 500× put/get | flush | checkpoint | Result |
|---|---|---|---|---|
| **JDK 11** | 500/500 | ✅ | ✅ | **PASS** |
| **JDK 17** | 500/500 | ✅ | ✅ | **PASS** |
| **JDK 21** | 500/500 | ✅ | ✅ | **PASS** |
| **JDK 25** | 500/500 | ✅ | ✅ | **PASS** |

No `--enable-native-access`, no `--add-opens` (FFM-only flags).

### 17.3a JDK 21 cannot load the shipped binding

JDK 21 ships `java.lang.foreign` but the class files won't load — all 444 classes are version 66, and the verifier rejects them before any API is touched:
```
java.lang.UnsupportedClassVersionError: io/slatedb/uniffi/Db has been compiled by a more recent
version of the Java Runtime (class file version 66.0), this version … only recognizes … up to 65.0
```
`--enable-preview` doesn't help (it gates preview APIs, not class-file versions). On 21, the JNA binding is the only route.

### 17.4 Fork maintenance costs
1. **Codegen bug.** `message` field on error variants collides with `Throwable.message`; patched 7 sites. Every upgrade risks re-introducing it.
2. **Version lockstep.** Binding must be generated from the exact release tag matching the native lib, or `UnsatisfiedLinkError`.
3. **Kotlin bridge mandatory.** `suspend` fns are awkward from Java; you write blocking wrappers.
4. **You maintain a fork.** Every upgrade: regenerate, re-patch, recompile, re-test.
5. **JNA overhead.** More per-call than FFM downcalls; unmeasured, likely negligible next to S3 latency.

### 17.5 Decision
- **JDK 22+:** official FFM binding. Zero fork maintenance. **Preferred.**
- **Pinned below 22 (incl. JDK 21):** JNA fork is proven; budget for §17.4. See `slatedb-jna-j11/README.md`.

---

## 18. RFC-Sweep Gaps & Corrections

A systematic read of all 28 SlateDB RFCs surfaced gaps a question-driven doc would miss. Tagged **[VERIFIED]** (confirmed against 0.14.1 source/JAR) or **[RFC]** (stated by the RFC; verify before relying).

### 18.1 ⚠️ Object store MUST support conditional writes (RFC 0001): **[VERIFIED]**, adoption gate
Manifest CAS + single-writer fencing rely on `put_if_not_exists`/`If-Match`. **AWS S3 only added conditional PUT in Aug 2024**; older/on-prem stores may lack it. RFC 0001 proposes a DynamoDB/MySQL txn-store fallback.
- **Blind spot:** every PoC ran on `file:///`/`memory:///` (free CAS), so this was **never exercised**. Confirm your target store supports conditional writes before adopting.

### 18.2 Detached-checkpoint lifecycle is unmanaged (RFC 0004/0005), an exactly-once hole
§6.3 creates a checkpoint per Flink barrier but never manages its lifetime:
- Expiry -> unrestorable state. If the SlateDB checkpoint expires before Flink restores, the clone source is gone. Use `lifetime=None` or `refreshCheckpoint`.
- No-expiry -> unbounded leak. Checkpoints accumulate, each pinning SSTs. Must `deleteCheckpoint` the prior one, keyed to Flink's retained-checkpoint count.
- Old DB generations leak. Clone-on-restore mints a new DB each time; old ones need `Db::destroy`. **[RFC]**
- **Iterator invalidation (RFC 0005):** a checkpoint expiring mid-scan throws `InvalidatedIterator`. Scans have no snapshot isolation, so rescale MUST use a checkpoint-pinned `DbReader`. **[RFC]**

### 18.3 Big-endian key-group prefix is mandatory (RFC 0016 REJECTED) **[VERIFIED]**
Custom comparators were **rejected** — SlateDB is bytewise-lexicographic permanently. The key-group prefix **must be big-endian**, or contiguous byte ranges break (little-endian sorts key group 256 before 1). Rescale, projection, and prefix bloom filters all depend on this. Flink's own serialization is big-endian for the same reason.

### 18.4 Segment-oriented compaction, a third layout option (RFC 0024) **[VERIFIED]** bound
§4 omits a third option: **one DB per subtask, each key-group bucket as a prefix-derived *segment*.** `withSegmentExtractor` is bound in Java. This collapses the N/P multiplier (one manifest, one WAL, one compactor per subtask) while giving per-segment L0 backpressure and atomic segment drop (`DrainSegmentSpec`). Caveats: extractor is **immutable at DB creation**; per-segment retention needs a custom Rust scheduler; still single-writer.

### 18.5 No observability / metrics plan (RFC 0021) **✅ CLOSED, see §19**
Resolved. §19 has the real 0.14.1 metric catalog (43 names, several RFC-guessed names were wrong) plus Flink wiring code. The default recorder is **no-op** — zero metrics unless you call `withMetricsRecorder`.

### 18.6 TTL from Java: lazy compaction-reclaim, NOT read-time expiry (RFC 0003/0017) **[VERIFIED, `SlateDbTtlE2E`]**
`putWithOptions(PutOptions{ttl})` is bound. **But `get` after TTL expiry still returns the value.** Expiry only takes effect when a compaction *merge* rewrites the SST. So SlateDB TTL is **lazy space reclamation**, not read-time filtering — weaker than Flink State TTL. A Flink cold tier must filter expiry itself (§13.7). TTL is wall-clock only (no event-time, no `OnReadAndWrite` refresh, `clock` not injectable). Custom compaction filters (RFC 0017) remain unbound.

### 18.7 `await_durable=true` is overstated as mandatory (RFC 0008), correcting §7.3
Barrier memtable-flush is the true durability point. `await_durable=false` + barrier-flush is still exactly-once and much faster. Writes group-commit per `flush_interval` (100ms). A sustained WAL-write failure puts the DB into **fatal read-only** (not mere backpressure).

### 18.8 WAL-on-fast-store (RFC 0009) **[VERIFIED]**, `withWalObjectStore` bound
Put the WAL on **S3 Express One Zone** via `withWalObjectStore` to cut ~1ms/write latency. Trade-off: single-AZ durability, tolerable since Flink replays uncheckpointed writes.

### 18.9 Operator error contract (RFC 0007) **[VERIFIED]**, `CloseReason.Fenced`
A fenced subtask gets `Error.Closed{reason=Fenced}` — the handle is dead, fail the task. Error triage: `Unavailable`/`Transaction` are **retryable**; `Closed`/`Data`/`Internal` are **fatal**. `Error` is `#[non_exhaustive]` (needs a default-fatal branch).

### 18.10 Smaller items (verify before relying)
- **CDC/`WalReader`** (RFC 0019) [VERIFIED]: shipped in binding; an alternative exactly-once path beyond clone-restore.
- **Cache warming** (RFC 0023) [RFC]: `warm_sst`/`evict_cached_sst` would cut cold-read latency after clone/rescale. Verify binding availability.
- **Prefix filters** (RFC 0022) [RFC]: bloom filters accelerate only `scan_prefix`, not range `scan`. A sidecar compactor must use the same `withFilterPolicies` AND merge operator, or results are silently wrong.
- **Custom merge from Java** (RFC 0006) [RFC]: whether a Java-defined merge function can be supplied is unverified. If not, sidecar compaction (§7) is incompatible with merge-based RMW.
- **Transactions** (RFC 0011) [RFC]: `begin`/SSI tagged as shipped but never exercised. Verify before designing around it. Long-running txns auto-expire (a §9 memory consumer).
- **Subcompactions** (RFC 0028) [RFC, post-0.14.1]: `max_subcompactions` (default 4) × `max_concurrent_compactions` ≈ 16 CPU threads/DB. Tune down for embedded.
- **Per-subtask size** (RFC 0020) [RFC]: `manifest()`/`estimate_size()` for no-I/O DB size measurement. Likely Rust-side.

### 18.11 Adequately covered (not gaps)
Compaction (§7/§8), checkpoints/clone/projection/union (§6.4/§6.6/§16.17), on-disk formats (§5C), FFM/JNA (§17), memory (§9), marshalling (§16.14), read-your-writes (§16.15).

### 18.12 Two sweep findings graduated to RUNNING
- §18.9 fencing, CONFIRMED: 2nd writer fences 1st, giving `Error.Closed{reason=FENCED}`.
- §18.6 TTL, CORRECTED: the doc assumed read-time expiry. Running showed `get` still returns expired values; only a compaction merge drops them.

---

## 19. Observability: SlateDB metrics & Flink wiring (✅ `SlateDbMetricsE2E`)

Real 0.14.1 catalog: **43 names / 125 label-series**, dumped from `DefaultMetricsRecorder.snapshot()`. Several RFC-guessed names were wrong.

**⚠️ Default recorder is no-op.** Zero metrics unless you call `DbBuilder.withMetricsRecorder(...)`.

### 19.1 Key metrics (verified names)

| Metric (`slatedb.*`) | Type | Watches | Risk |
|---|---|---|---|
| `db.l0_sst_count` | gauge | L0 buildup -> write-stall proximity | §8 |
| `db.l0_stall_count{type}`, `db.backpressure_count` | counter | writes actually stalling | §8, §8.1 |
| `db.total_mem_size_bytes`, `db.wal_buffer_estimated_bytes` | gauge | native off-heap growth | §9 silent-OOM |
| `db.write_ops`, `db.request_count{op}` | counter | write/read throughput (op = get/put/…) | — |
| `db.wal_flush_bytes`, `db.l0_flush_bytes`, `db.immutable_memtable_flushes` | counter | flush volume/rate | §7 |
| `db_cache.access_count{entry_kind,result=hit\|miss}` | counter | **block/meta cache hit rate** (8 series: block/index/filter/stats × hit/miss) | §9 |
| `db.sst_filter_{positive,negative,false_positive}_count{kind}` | counter | bloom-filter effectiveness | §5B |
| `compactor.running_compactions{worker_id}` | up-down | compaction concurrency / stuck | §8 |
| `compactor.last_compaction_timestamp_sec`, `compactor.total_throughput_bytes_per_sec`, `compactor.bytes_compacted{worker_id}` | gauge/counter | **compaction lag** | §8, §16.13 |
| `gc.deleted_count{resource}`, `gc.count` | counter | GC activity (§16.13) | — |
| `object_store.request_count{api,component,op,store_type}` | counter | **S3 request volume -> cost** | §11 |
| `object_store.request_duration_seconds{…}` | **histogram** | **S3 latency incl. p99/p999 tail** (min/max/sum/count/buckets) | §11 |
| `object_store.error_count{…}` | counter | S3 error rate / retries | §11 |

### 19.2 Flink wiring: poll the snapshot into a MetricGroup

`snapshot()` / `metricByNameAndLabels(name, labels)` -> `Metric` -> sealed `MetricValue` (`.v1()` = `Long` for Counter/Gauge/UpDownCounter; `Histogram.v1()` -> `HistogramMetricValue`). Register Flink gauges that pull from the recorder on each scrape:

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

One recorder per subtask -> auto-namespaced by Flink's subtask index. Alternative: implement `MetricsRecorder` yourself (push model, more code, incurs UniFFI callback overhead).

---

## Appendix A: Verification Provenance
- API: `bindings/uniffi/src/{db,admin,builder,db_cache,settings}.rs`
- Defaults: `slatedb/src/config.rs`, `db_cache/mod.rs`, `db/builder.rs`
- Version: slatedb 0.14.1 (2026-07-01)
- Behavior: RFCs 0002/0004/0024/0025, cross-checked against shipped code

---

## Appendix B: References

Pin SlateDB source to `v0.14.1` tag for stability. Flink links pinned to release-1.20 / release-2.3.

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

