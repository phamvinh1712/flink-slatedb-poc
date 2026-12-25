# Design-doc gap review and fix plan: SlateDB state backend

This is a diff of `flink-slatedb-backend` against the design doc (README §0-§18), done on
2026-08-14. Method: read the design's own risk lists (§11, §12, §16.5, §17) and the detailed
design (§6, §15.7), then verify each commitment against the source and the executed
`SQL-SUPPORT-MATRIX.md`. Every claim below carries a file and line.

The plan is written for step-by-step execution. Phases are ordered by severity. Phase 1 and
Phase 2 are correctness bugs; do them first and do not reorder them below anything.

---

## 1. Verdict

Covered and verified as covered (no action):

- Key encoding matches §6.1/§17.3: big-endian key group, then state id, then key, then
  namespace, through Flink's own `CompositeKeySerializationUtils` including its ambiguity
  rule (`SlateDbKeyEncoder.java:54-105`).
- §16.2's flush bug is handled: `flushWithOptions(MEM_TABLE)` runs before the checkpoint pin
  at both call sites (`SlateDbResource.java:485,650`).
- §17.2's iterator-invalidation rule is followed: the scale-down scan-copy reads through a
  `DbReader` pinned to the source checkpoint (`SlateDbResource.java:530-532`).
- §12.8(a) is covered by test now: a post-barrier write is discarded on restore
  (`SlateDbCheckpointLifecycleTest`). The README §12 entry still says it is open; Phase 8
  fixes the text.
- Metrics (§18), settings passthrough (§15.7d), orphan-pin sweep with the name-prefix guard,
  and the generation-directory scheme all exist as described.

Gaps and risks found, ordered by severity:

| # | Gap | Severity | Phase |
|---|---|---|---|
| 1 | Confirmed wrong results under SQL window aggregation (matrix rows 15, 17). Prime suspect: the executor breaks program order inside one request batch | Correctness, live | 1 |
| 2 | Savepoint pins are deleted by the next completed checkpoint; retention of more than one checkpoint unpins restorable checkpoints; the orphan sweep kills older retained pins and savepoint pins | Correctness, data loss | 2 |
| 3 | No serializer metadata in the checkpoint pointer; a schema change restores as garbage instead of failing (design doc never covers schema evolution at all) | Correctness, silent | 3 |
| 4 | `NO_CLAIM` restore runs the job but every checkpoint fails; nothing names the fix. §17.9's error taxonomy (retry `Unavailable`/`Transaction`, fail the rest) is unimplemented; every transient store error is a task failover | Operability | 4 |
| 5 | §4.1/§9's shared block cache across the subtask DBs of one TaskManager is not wired (`withDbCache` never called); §17.8's WAL-on-fast-store (`withWalObjectStore`) is not reachable by any option | Memory model, config | 5 |
| 6 | Disposing a savepoint or retained checkpoint leaks its pin forever; the documented cleanup ("a store lifecycle rule") would delete objects that live checkpoints still reference | Lifecycle | 6 |
| 7 | §17.1 conditional writes: still never tested against anything but `file://` | Adoption gate | 7 |
| 8 | Smaller: TTL bytes never reclaimed (§17.6), embedded compactor thread defaults (§17.10), no soak/RSS measurement (§16.5, §12.5), stale doc claims | Cost, docs | 8 |

Accepted divergences, document-only: per-subtask DB instead of §14.1's shard-per-bucket
(the scan-copy cost on scale-down is the documented trade); heap timers (§15.7 phase 6
shortcut); §13 hybrid tiering is a pattern, not this backend; §16.23 idle-shard parking does
not apply when every subtask owns exactly one live DB.

## 2. Ground rules

Same as TEST-PLAN.md §3: `main()`-style tests, `file:///` store with the leading-slash split,
JDK 23+, the two native JVM flags, regenerate `cp.txt` after pom changes, CLAIM mode on
restores. Reread that section before starting.

---

## Phase 1: the window-aggregation wrong results

### What is known

`SQL-SUPPORT-MATRIX.md` rows 15 and 17. `win_tumble_onephase_diag` (event-time TUMBLE forced
through `AsyncStateWindowAggOperator` with `table.optimizer.agg-phase-strategy=ONE_PHASE`) and
`win_tumble_proctime` both return wrong window contents on this backend: windows coalesce,
boundaries go missing, one window holds several windows' counts. The triangulation run
(HashMap + async enabled, so the same operator through `AsyncKeyedStateBackendAdaptor`)
matches the sync baseline.

That triangulation is weaker than the matrix note treats it. The adaptor executes every
request synchronously at submission, so it erases all concurrency. It cannot tell "this
backend reorders requests" apart from "the operator races on any truly asynchronous backend".

### The code-level suspect

`SlateDbRequestContainer.java:16-19` states the assumption the whole executor rests on:

> Flink guarantees that two requests for the same key are not in flight at once, so a read
> and a write to one key never race within a container.

That guarantee holds across records (the async controller blocks a second record's requests
on the same key). It does not hold for requests issued from one record context without
future-chaining, and window operators issue exactly such sequences when they flush buffered
rows per (key, window).

The executor then runs phases: all reads, then one `WriteBatch`, then iterations
(`SlateDbStateExecutor.java:130-132`). Two consequences when one container holds two requests
for the same (key, namespace):

- Write submitted before read: the read is issued against the DB in the read phase, the
  write commits after. The read returns the pre-batch value. Program order inverted.
- Two `LIST_ADD`s (read-modify-write): both reads resolve the same base blob, both merges
  are built from it, last write wins. The first append is lost.

The matrix's window symptom (several windows collapsed into one bucket) is what repeated
stale-read-then-rewrite produces.

### Steps

1. Attribute. Add `org.apache.flink:flink-statebackend-forst:2.3.0` (test scope) and run
   specs 15 and 17 on ForSt (`state.backend.type: forst`, async enabled). ForSt is truly
   asynchronous, so it separates the two hypotheses. If its native library refuses to load
   on this machine, skip attribution and rely on step 2.
   - ForSt also wrong: Flink operator bug. Record it in the matrix notes with the ForSt
     evidence, file it upstream, and still do steps 2 and 4, because the phase inversion
     exists regardless and can bite any operator.
   - ForSt right: the bug is here. Continue.
2. Detect. Stamp each request with an arrival sequence number in
   `SlateDbRequestContainer.offer` (an `IdentityHashMap<StateRequest, Integer>` plus a
   counter). Behind a system property `slatedb.batch.conflict.check=true`, have
   `executeBatchRequests` group the container's requests by serialized key bytes (wrap the
   array; `byte[]` has identity equals) and log every key touched more than once, with
   request types and arrival order. Run spec 15 at parallelism 1 with the property on. The
   log either shows write-then-read / double-rmw pairs in one container, or it clears the
   executor and the hunt moves to the operator.
3. Reproduce without SQL. A `KeyedProcessFunction` with `enableAsyncState()` that calls
   `state.asyncUpdate(x)` and immediately `state.asyncValue()` without chaining the futures,
   at a rate that fills batches. Assert the read sees the write. This pins the contract
   independent of the window operator and becomes the regression test.
4. Fix: conflict-aware waves. Using the arrival order from step 2, walk the container's
   requests in submission order and cut it into consecutive waves. Start a new wave when the
   next request touches a key (or, for map prefix operations such as `CLEAR`,
   `MAP_IS_EMPTY`, `MAP_ITER*`, a prefix) that an earlier request in the current wave
   touched, unless both are plain non-rmw writes (two puts in one `WriteBatch` apply in
   order, last wins, which is correct). Execute waves strictly one after another, each with
   the existing read-then-write-then-iterate phasing. A container with no conflicts is one
   wave, so the common case (group agg, joins, everything that already passes) keeps its
   current shape and cost.
5. Verify. Rerun the full SQL matrix and all five DataStream mains. Expected flips:
   spec 15 to PASS, spec 17 to PASS. `win_tumble` (row 12) stays SYNC_FALLBACK: that one is
   the planner's two-phase choice, not this bug. Update `SQL-SUPPORT-MATRIX.md` and its
   notes, and the README §15.5/§15.7 scope sentence that still claims SQL window agg works
   as-is. Add the step-3 repro to `run-tests.sh`.

### Acceptance

- Zero WRONG_RESULT rows in the matrix, or a row attributed upstream with ForSt evidence.
- The step-3 regression test is green and wired into `run-tests.sh`.
- The conflict detector stays in the code behind its property.

### Outcome (2026-08-14/15): fix landed, real, and only partial. Not the full acceptance bar.

The suspect was right and the fix works: `SlateDbRequestContainer` now tracks arrival order,
and `SlateDbStateExecutor.splitIntoWaves` cuts a batch into consecutive, internally
conflict-free waves (same key/prefix and not both plain writes forces a new wave), running
each wave's full read-then-write-then-iterate pass before the next starts. The step-3 repro
(`SlateDbBatchOrderingTest`: one key, 20000 records, unchained `asyncUpdate` then
`asyncValue()` per record) went from 20000/20000 mismatches to 0/20000. Wired into
`run-tests.sh`. Merged the conflict logger into the fix itself rather than building it
separately first: `LOG_CONFLICTS` (`-Dslatedb.batch.conflict.check=true`) logs every batch a
conflict forces into more than one wave; the split itself is not gated behind it, since a
correctness fix should not be opt-in. All five pre-existing `main()` tests, the Phase 3 JUnit
suite, and `SlateDbPinnedLimitsTest` stay green after the change - no regressions found.

Attribution step (1) was skipped: the standalone repro already isolated the bug to this
backend's executor without needing ForSt as a control.

Verification (step 5) did not get the expected flip. `win_tumble_onephase_diag` (row 15,
event-time, forced one-phase) improved sharply - from several coalesced windows with
boundaries missing entirely down to exactly one missing window, the last one at the end of
the bounded stream, everything else byte-for-byte correct - but did not reach PASS.
`win_tumble_proctime` (row 17) shows **no improvement at all**: the same multi-window
coalescing as before the fix. Since one spec improved sharply and the other did not at all,
they most likely do not share a single root cause. What Phase 1 fixed (unchained same-key
requests within one flush breaking program order) is real and was worth fixing on its own,
but it is evidently not the only thing wrong with window aggregation on this backend. Two
follow-ups this review did not have time for, left for whoever picks this up next:

1. Why `win_tumble_proctime` is untouched by a fix that helped the structurally similar
   event-time case. Proctime window firing is driven by a background timer thread rather
   than record processing, which may create a request pattern `splitIntoWaves` does not
   see as conflicting when it should (e.g. cross-namespace bookkeeping state shared by
   multiple independent timer firings, which the current conflict rule - same exact
   key/prefix only - would not catch).
2. The one remaining missing window in `win_tumble_onephase_diag`, always the last one at
   end-of-stream: shape suggests a shutdown/drain race (the window's write not yet visible
   to the collect sink when the bounded job finishes) rather than a batch-ordering bug.

`SQL-SUPPORT-MATRIX.md`'s notes carry the detailed before/after evidence. Re-opened rather
than closed: WRONG_RESULT rows are not zero, and neither remaining case has a ForSt-backed
upstream attribution. Moving to Phase 2 per the user's direction, with these two left as
explicitly open findings rather than silently dropped.

### Superseded by WINDOW-AGG-FIX-PLAN.md (2026-08-15)

The two open findings above got a full investigation of their own, with its own steps and its
own acceptance bar - see that file. Outcome, in short: `win_tumble_onephase_diag` is root-caused
and upstream (`flink-table-runtime`'s `AsyncStateAggCombiner#asyncCombine` skips registering a
window's firing timer when that window's only data arrives in the same flush the terminal
watermark itself triggers, and nothing else fires it), confirmed by a request trace showing this
backend's own request handling is clean, and promoted to a permanent WRONG_RESULT row.
`win_tumble_proctime` turned out not to share that mechanism - real rows go missing, not just a
last window, and the failure does not reproduce deterministically - and stays open, better
characterized rather than fixed. The null-namespace defensive throw, the request trace flag, and
`SlateDbWindowStateDump` landed regardless and stay in the codebase. Phase 1 is closed; further
window-aggregation work is WINDOW-AGG-FIX-PLAN.md's, not this file's.

---

## Phase 2: savepoint and retention pin lifecycle

### What is broken, with evidence

`snapshot()` ignores its `CheckpointOptions` (`SlateDbKeyedStateBackend.java:294-308`). Every
snapshot pins `flink-cp-<id>` (`SlateDbResource.java:653-654`) and enters `pendingCheckpoints`.
Three failure modes follow:

1. Savepoints die while the job runs. Flink draws savepoint ids from the checkpoint id
   counter. `notifyCheckpointComplete(N)` deletes the pins of every pending id below N
   (`SlateDbKeyedStateBackend.java:311-318`). Take a savepoint at id 15, let checkpoint 16
   complete, and the savepoint's pin is gone. The savepoint directory still exists and
   restore from it fails. Stop-with-savepoint happens to survive because nothing completes
   after it; periodic or manual savepoints on a running job do not.
2. `state.checkpoints.num-retained` above 1 is unsupported and nothing says so. Flink keeps
   chk-N and chk-N-1 restorable; the same headMap logic unpins N-1 the moment N completes.
   Restore from the older retained checkpoint fails.
3. The orphan sweep deletes every `flink-cp-*` pin below the restore point at each source
   path (`SlateDbResource.java:332-348`). Restore from chk-20 and the pins of retained
   chk-19, chk-18, and any savepoint taken before 20 on that path are swept. Rolling back
   two checkpoints, restoring a savepoint after a failover restore: both break.

No backend test touches savepoints; all five mains use checkpoints.

### Steps

1. Make `snapshot()` read `checkpointOptions.getCheckpointType()`. For a savepoint: pin as
   `flink-sp-<id>`, always with unbounded lifetime (null, regardless of
   `checkpoint.lifetime`), and never insert into `pendingCheckpoints`. Thread a kind/name
   parameter through `SlateDbResource.checkpoint(...)`.
2. Retention-aware subsumption. Read `CheckpointingOptions.MAX_RETAINED_CHECKPOINTS`
   (default 1) when the backend is built. Keep a deque of completed pins; on
   `notifyCheckpointComplete(N)` move N from pending to completed, then delete only pins
   beyond the newest `num-retained` completed ones. Keep `notifyCheckpointSubsumed` and
   `notifyCheckpointAborted` exactly as they are; those are explicit signals.
3. Sweep bounds. `sweepBelow` must never match `flink-sp-*`, and must keep the newest
   `num-retained` `flink-cp-*` pins at or below the restore point, sweeping only what is
   older than those. The name-prefix guard for unnamed clone pins stays.
4. Refresh: `refreshCheckpoints` currently walks `flink-cp-*`
   (`SlateDbResource.java:684` area). Savepoint pins are created unbounded so they need no
   refresh; confirm the walk does not accidentally shorten them.
5. Tests, one new main `SlateDbSavepointJobTest`:
   - Leg A: run with checkpointing, `jobClient.triggerSavepoint(dir, NATIVE)`, let two more
     checkpoints complete, cancel, restore from the savepoint at a different parallelism.
     Counters continue.
   - Leg B: `num-retained: 2`, cancel after chk N, restore from chk N-1. Works.
   - Leg C: restore from chk N (sweep runs), cancel, restore from chk N again. Works, and
     leg A's savepoint still restores after it.
6. Update README §15.7d (the lifecycle description changes) and §11's second risk row.

### Acceptance

All three legs green; existing five mains green; the savepoint test in `run-tests.sh`;
TEST-PLAN.md §8 pin list gains "savepoint pin survives later checkpoints and sweeps".

### Outcome (2026-08-15): all three legs land, no regressions.

`snapshot()` now reads `checkpointOptions.getCheckpointType().isSavepoint()`: a savepoint pins
under `flink-sp-*` with an unbounded lifetime and never enters `pendingCheckpoints`, so
`notifyCheckpointComplete` for a later checkpoint id cannot unpin it (step 1). `SlateDbStateBackend`
reads `CheckpointingOptions.MAX_RETAINED_CHECKPOINTS` (default 1, rejected below 1) and threads it
into both `SlateDbResource` and `SlateDbKeyedStateBackend`; `notifyCheckpointComplete` moves the
completed id from pending to completed and evicts down to the newest `numRetainedCheckpoints` rather
than to one (step 2). `sweepBelow` sorts the `flink-cp-*` candidates below the restore point
newest-first and keeps `numRetainedCheckpoints - 1` of them before deleting the rest; the name-prefix
guard already kept it off `flink-sp-*` (step 3). The refresh walk was already scoped to `flink-cp-*`
by name, so nothing there needed to change (step 4) - confirmed by reading, not only by the new test
passing.

New test, step 5: `SlateDbSavepointJobTest`, one base job (`num-retained: 2`) driven through a
savepoint and two more checkpoints, then three restores. Leg A restores from the savepoint at a
different parallelism after those two checkpoints completed - the exact failure mode in the bug
report - and passes. Leg B restores from chk-(N-1) rather than chk-N and passes, which the old
single-newest eviction could not do regardless of the option. Leg C restores from chk-N (running the
sweep), restores from chk-N again (checking the sweep did not delete its own restore point), then
restores from the savepoint a third time (checking neither sweep touched it). All 14 checks pass.

Fixing this surfaced a stale-build trap worth recording. `mvn -q test-compile` reported success once
already, incrementally, after the `SlateDbResource` constructor and `checkpoint()` method both grew a
parameter, while `SlateDbCheckpointLifecycleTest.java` still called both old signatures at eight call
sites. Nothing caught it until `mvn -q clean test-compile` forced a full recompile and the compiler
rejected all eight. The incremental compiler did not consider the test file stale even though a class
it calls directly had changed its constructor and method signatures. A clean compile is worth running
after any signature change to a class other tests call directly, not only a `test-compile`.

Regressions: all five pre-existing `main()` tests, `SlateDbPinnedLimitsTest`, and
`SlateDbBatchOrderingTest` stay green. Wired into `run-tests.sh`. TEST-PLAN.md §8 gained the pin;
README §15.7d and §11 updated.

---

## Phase 3: serializer metadata in the pointer

The pointer (VERSION 2) carries only the state-name-to-id map
(`SlateDbCheckpointPointer.java`). No `TypeSerializerSnapshot` is written anywhere in
`src/main` (grep confirms). Change a POJO field and restore: the old bytes meet the new
serializer and the job continues on garbage. Cobble and ForSt both refuse this with
`StateMigrationException`. The design doc has no section on schema evolution; this plan is
the fix for the doc gap too.

### Steps

1. Bump the pointer to VERSION 3. After the name-to-id map, write per state: the namespace
   serializer snapshot and the value serializer snapshot(s) (map state: user-key and value),
   plus one backend-wide key serializer snapshot. Use Flink's own
   `StateMetaInfoSnapshot` and `StateMetaInfoSnapshotReadersWriters` rather than inventing a
   format; RocksDB's `RegisteredKeyValueStateBackendMetaInfo` shows the pattern.
2. The state objects already hold the serializers; keep a name-to-meta registry in
   `SlateDbKeyedStateBackend` and hand it to `resource.checkpoint(...)` next to
   `stateIdsByName`.
3. On restore, in `createStateInternal`: when the restored pointer carries metadata for the
   state name, run `resolveSchemaCompatibility` against the new serializers. Incompatible:
   throw `StateMigrationException` naming the state and both serializers. Compatible-after-
   migration: throw `UnsupportedOperationException("State migration not supported yet")`,
   which is what ForSt does. Same check for the key serializer at backend open.
4. A VERSION 2 pointer restores with a logged warning and no validation, so existing
   checkpoints stay readable.
5. Test: write with `Types.LONG` value state, checkpoint, restore the same state name with
   `Types.STRING`. Assert `StateMigrationException`, not garbage. Flip TEST-PLAN.md §8
   item 5 from "pin the garbage" to this assertion.

### Acceptance

V3 round-trips; V2 still restores; the migration test is green; all existing mains green
(their pointers grow by the snapshot bytes; the job test asserts handles stay pointer-sized,
so raise its size bound deliberately).

---

## Phase 4: claim-mode fail-fast and the error taxonomy

### 4a. NO_CLAIM

Today (§15.7c): the restore succeeds, the job runs, and every checkpoint fails with an
`IllegalStateException` about a forced full snapshot. A job that runs and cannot checkpoint
is the worst failure shape. Find the first point where the backend can see the forced
full-snapshot request (the `CheckpointType` on `checkpointOptions` in `snapshot()`), and
throw `UnsupportedOperationException` with the exact fix in the message:
`set execution.state-recovery.claim-mode: CLAIM (this backend restores by cloning a pinned
checkpoint and cannot materialize a self-contained full snapshot)`. If the claim mode is
visible earlier (at restore), fail there instead; earlier is better. Pin test: NO_CLAIM
restore dies with a message containing `claim-mode`.

### 4b. Error taxonomy (§17.9)

`SlateDbStateExecutor` fails every request on any error (`failAll`, line 832-841). §17.9
says: retry `Unavailable` and `Transaction`, treat `Closed`, `Data`, `Internal`, and anything
unknown as fatal, and a fenced handle means the task must fail.

1. Find the uniffi exception types (`javap` over `io.slatedb.uniffi` in
   `slatedb-uniffi-0.14.1.jar`; §17.9 names `CloseReason.Fenced`).
2. In the executor, unwrap the cause chain; on a retryable type, retry that request (or that
   write batch) up to 3 times with 50/200/800 ms backoff, skipping retries once `shutdown`
   is set. Everything else fails as today.
3. On `Closed{reason=Fenced}`, make the failure message say another writer fenced this
   database and the task restart is the designed recovery (§17.9, §6.6).
4. Test: a second `Db` opened on the same generation path fences the first
   (`SlateDbFencingE2E` shows how). Assert the first executor's next batch fails with the
   fenced message. The retry path has no clean injection point without a fault-injecting
   store; implement it, log each retry, and leave it covered by the fencing test only.

### Acceptance

Both pin tests green; retries logged and capped; no retry loop during shutdown (the failover
test would hang if this regresses).

---

## Phase 5: shared cache and WAL store options

`SlateDbResource` calls exactly one builder method beyond the required ones:
`withMetricsRecorder` (`SlateDbResource.java:238`). Two design features are builder-only and
therefore unreachable through the `settings.*` passthrough:

- §4.1/§9.1a, verified in §16.20: one `DbCache.newFoyerCache` shared by every DB in the
  process, so N slots do not multiply the block cache. Safe per §12.7 (per-DB scope ids).
- §17.8: `withWalObjectStore`, the WAL on a faster store.

The local-disk object-store cache (§16.21) needs no work: it is a settings key
(`object_store_cache_options.root_folder`); Phase 8 documents it in §10.

### Steps

1. `state.backend.slatedb.cache.shared-bytes` (long, default 0 = off). When set, a
   process-wide static `DbCache` (created once, synchronized, sized by the option) is passed
   to every resource's builder via `withDbCache`. Two jobs in one TM share it by design;
   note that in the option description.
2. `state.backend.slatedb.wal.object-store.uri` (string, optional). When set, resolve a
   second `ObjectStore` and call `withWalObjectStore`. Reject the option when the WAL is
   disabled via settings, since it would silently do nothing.
3. Validate both in `configure()` like the existing options (the load test pattern).
4. Tests: extend `SlateDbStateBackendLoadTest` with rejection cases. One job-test leg with
   `shared-bytes` set and parallelism 2: both subtasks run, counters correct (the §16.20
   no-cross-contamination property, now under Flink). One leg with the WAL store pointed at
   a second temp dir: assert WAL files land there and restore still works.

### Acceptance

Options documented in README §10; load-test checks green; both job legs green.

---

## Phase 6: pin disposal and safe generation cleanup

Two lifecycle holes, one tool.

- Disposal leak: `flink savepoint --dispose`, or deleting a retained checkpoint directory,
  removes the pointer but never the pin. The pinned SlateDB checkpoint holds its SSTs
  against compaction forever.
- The README's cleanup advice (§15.7d, §11, §17.2: "a store lifecycle rule on the state
  prefix does the same job today") is unsafe as written. An age-based rule deletes SSTs that
  a still-pinned checkpoint references; pins are metadata, not protection, to the store.

### Steps

1. New `SlateDbStateTool` in `src/main` (a plain main, it ships with the backend):
   - `inspect <flink-checkpoint-or-savepoint-dir>`: load `_metadata` with
     `Checkpoints.loadCheckpointMetadata` (the job test already does this), find the
     SlateDB pointers, print db path, slate checkpoint id, pin name per subtask.
   - `dispose <dir> --uri <store-uri>`: for each pointer, open `Admin` on the db path and
     `deleteCheckpoint` (idempotent). Print what is now safe to delete.
   - `sweep-generations <root-path> --uri file:/// [--apply]`: dry-run by default. Walk
     `<root>/<job>/<operator>/<subtask>/g<n>` on the local filesystem, and delete a
     generation only when it is not the newest one holding a database and
     `listCheckpoints` at it returns no pins at all, named or unnamed (an unnamed pin is a
     live clone's parent hold; §15.7d explains why deleting those loses data). `file://`
     only in this version, because the uniffi binding cannot list a remote prefix.
2. Correct the three README passages to: use `SlateDbStateTool dispose` when retiring a
   savepoint or retained checkpoint, and drive any store-side deletion from the sweep's
   dry-run output, never from object age alone.
3. Test: extend `SlateDbCheckpointLifecycleTest`: build three generations through induced
   restarts, run the sweep dry-run (asserts the plan), then `--apply`, then restore and read
   everything back.

### Acceptance

Tool commands work against the lifecycle test's fixtures; README passages replaced; the
extended lifecycle checks green.

---

## Phase 7: conditional writes on a real store (timebox: one day)

§17.1 and §12.11: manifest CAS and fencing need conditional PUT, everything so far ran on
`file://`, and this gates adoption. Steps:

1. `docker run -p 9000:9000 minio/minio server /data`, create a bucket.
2. Find how the binding's `ObjectStore.resolve` takes S3 endpoint and credentials (the
   `object_store` crate reads `AWS_ENDPOINT_URL`, `AWS_ACCESS_KEY_ID`,
   `AWS_SECRET_ACCESS_KEY`, `AWS_ALLOW_HTTP`; verify against the jar).
3. Run `SlateDbBackendJobTest` with the store URI switched to the bucket through an env
   override (add `SLATEDB_TEST_URI` support to the test config helper).
4. Whatever happens is the deliverable. Green: §17.1 gets "verified against MinIO
   <version>". Red on CAS: the exact error text goes into §17.1 and §11, which is the
   warning the design asked for.

---

## Phase 8: small items

1. TTL space reclaim (§17.6, §15.7c caveat). Timebox two hours: check whether `WriteBatch`
   has a per-entry put-with-options overload in the binding. Without it the executor's
   batched writes cannot carry a TTL and the item ends there; write that finding into
   §15.7c. With it: when a state's descriptor carries TTL, mirror the Flink TTL into
   `PutOptions.ttl` so compaction eventually drops expired bytes. Reads never change
   (SlateDB TTL does not filter reads, §17.6), so this is disk-only.
2. Embedded compactor defaults (§17.10): check whether
   `compactor_options.max_concurrent_compactions` / subcompaction settings exist as settings
   keys; if so, add a recommended-embedded block to README §10 (about 16 threads per DB at
   stock defaults is the §17.10 number to quote). No code unless a key is missing.
3. Soak bench `SlateDbSoakBench` (main, excluded from `run-tests.sh`): 10-30 minutes,
   parallelism 2, steady keyed writes with checkpoints, sampling RSS (`ps -o rss`) and the
   backend's own gauges (`memSizeBytes`, `l0SstCount`, stall counters). Output: peak
   RSS per DB against §9.4's reserve and §12.5's 1.25 fragmentation guess. This answers
   §16.5's "nobody measured §8/§9 under load" at the backend level.
4. Doc corrections, one commit: §15.7 scope sentence (SQL window agg claim contradicted by
   the matrix), §12 item 8(a) marked covered by `SlateDbCheckpointLifecycleTest`, §15.7
   cross-link to `SQL-SUPPORT-MATRIX.md`, and verify TEST-PLAN.md Phase 4's four false
   sync-fallback claims are fixed (as of this review `SlateDbStateBackend.java:35` still
   carries the wrong adaptor sentence).

---

## Order and effort

| Phase | What | Size |
|---|---|---|
| 1 | Window bug: attribute, detect, fix waves, re-run matrix | 1-2 days |
| 2 | Savepoint/retention pins + savepoint test | 1-2 days |
| 3 | Serializer metadata V3 + migration test | 1-2 days |
| 4 | NO_CLAIM fail-fast + error taxonomy + fencing test | 1 day |
| 5 | Shared cache + WAL store options | 0.5-1 day |
| 6 | State tool + safe cleanup + doc fixes | 1 day |
| 7 | MinIO conditional-write check | timeboxed 1 day |
| 8 | TTL put-through probe, compactor doc, soak bench, doc pass | 1 day |

Do not start Phase 5 or later while any matrix row still reads WRONG_RESULT: correctness
first, then options.

## Acceptance checklist

- [ ] Matrix has no WRONG_RESULT rows, or each one carries a ForSt-backed upstream
      attribution; the unchained write-read repro runs in `run-tests.sh`.
- [ ] Savepoints survive later checkpoints, sweeps, and restores; `num-retained > 1`
      restores work; `SlateDbSavepointJobTest` in `run-tests.sh`.
- [ ] A changed serializer fails restore with `StateMigrationException`; V2 pointers still
      restore.
- [ ] NO_CLAIM dies at restore naming `claim-mode`; a fenced task fails with the designed
      message; retryable errors retry with a cap.
- [ ] Shared cache and WAL store options exist, validate, and pass their job legs.
- [ ] `SlateDbStateTool inspect|dispose|sweep-generations` works; the unsafe lifecycle-rule
      advice is gone from the README.
- [ ] §17.1 records a real-store result, green or red.
- [ ] README §10/§12/§15.7 corrected; soak numbers recorded next to §9.4.
