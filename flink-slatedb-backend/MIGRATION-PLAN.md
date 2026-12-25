# Migrate a job between RocksDB and SlateDB: what works, what to build, how to test it

The two questions this plan answers, as of 2026-08-15:

1. Can a Flink job move from RocksDB to SlateDB, or back, carrying its state? **No, in
   neither direction.** RocksDB to SlateDB: our restore refuses any handle that is not our own
   pointer (`SlateDbResource.java:237-241`, "A SlateDB job can only restore from a SlateDB
   checkpoint"). SlateDB to RocksDB: taking a canonical savepoint from an async backend is
   refused by Flink itself before our backend is asked, and the refusal fails the whole job
   (pinned in `SlateDbPinnedLimitsTest.canonicalSavepointFails`).
2. Is there test coverage for migration? **Only of its absence.** Two pins assert the failure
   modes (`canonicalSavepointFails`, `noClaimRestoreFails`). COVERAGE-GAP-PLAN.md's ledger
   skipped Cobble's canonical family as not applicable; this plan supersedes that row for the
   import direction.

Everything in section 1 was verified against the Flink 2.3.0 sources and this module on
2026-08-15. Do not re-derive it. The ground rules of `TEST-PLAN.md` §3 (run command, native
flags, `file:///` leading-slash split, `cp.txt`) apply throughout.

---

## 1. Verified facts

1. The only migration vehicle is the canonical savepoint. Native formats cannot cross:
   RocksDB SST files and SlateDB SST files are different formats with different readers, in
   both directions. Canonical savepoints exist exactly for this (RocksDB, HashMap and Cobble
   all read and write them; Cobble's `restoresRocksDbCanonicalSavepointValueListAndMapState`
   is the proof it works between engines).
2. Export is blocked upstream. `StreamOperatorStateHandler.snapshotState` (flink-runtime
   2.3.0) checks `isCanonicalSavepoint` on the async path and throws
   `UnsupportedOperationException("Not supported yet.")` before calling
   `asyncKeyedStateBackend.snapshot(...)`. The sync path instead calls
   `prepareCanonicalSavepoint(keyedStateBackend, ...)`, which uses
   `CheckpointableKeyedStateBackend.savepoint()` - an interface our async backend never sees.
   No capability flag exists to opt in. In-job canonical export from any async backend is
   impossible in Flink 2.3 without patching Flink.
3. Import is entirely ours to implement. On restore, Flink hands the backend builder a
   `Collection<KeyedStateHandle>` with no format gate; a canonical savepoint arrives as
   `KeyGroupsSavepointStateHandle` (subclass of `KeyGroupsStateHandle`, both in flink-runtime).
   Today `SlateDbResource.open` (line 230) converts each handle via
   `SlateDbCheckpointPointer.fromKeyedStateHandle` and throws cleanly on anything foreign.
4. The parsing machinery ships in flink-runtime 2.3.0 and is reusable:
   `org.apache.flink.runtime.state.restore.FullSnapshotRestoreOperation` (yields `KeyGroup` /
   `KeyGroupEntry` per state, handles the serialization proxy and key-group compression),
   `FullSnapshotAsyncWriter` plus `FullSnapshotResources` plus `KeyValueStateIterator` for the
   writing side, and `ListDelimitedSerializer` for the list value format. RocksDB's own full
   restore is a thin wrapper over the same classes.
5. Key layouts differ by exactly two bytes. Canonical entries carry RocksDB-shaped composite
   keys `[keyGroup][key][namespace]` (`[userKey]` appended for maps), built with
   `CompositeKeySerializationUtils`, including the variable-length ambiguity rule. Ours is
   `[keyGroup][stateId:2][key][namespace][userKey?]` built with the same utility class and the
   same key-group width formula (`SlateDbKeyEncoder` javadoc; width 1 byte up to
   maxParallelism 128, else 2). Flink enforces equal maxParallelism across a restore, so the
   widths always match. Transcoding a key is: keep the key-group bytes, insert or remove the
   two state-id bytes, keep the rest verbatim.
6. List values differ. Canonical list state is `ListDelimitedSerializer` format (elements
   separated by a delimiter byte, read serializer-driven, so element bytes containing the
   delimiter are safe). Ours is count-prefixed: `writeInt(size)` then per-element
   `writeInt(len)` plus bytes (`SlateDbListState.java:85-91`). One of the two sides must
   transcode, or our format changes (section 3). Resolved there: ours changed to match theirs.
7. Map values carry a one-byte null flag on both sides (ours: `SlateDbMapState` javadoc and
   line 146; RocksDB: its null-sensitive value serialization). Whether the flag byte means the
   same thing in both is a one-vector test, not an assumption. Resolved in section 3's Outcome:
   byte-identical, no transcode needed.
8. Value, reducing and aggregating values are plain serialized bytes on both sides. No
   transcode.
9. Our state-name-to-id map already persists and restores through the pointer
   (`SlateDbKeyedStateBackend.java:90` and `:138`, `SlateDbCheckpointPointer.stateIds`).
   Import can mint fresh ids and hand them to the same mechanism.
10. Timers: this backend only ever creates heap priority queues
    (`SlateDbKeyedStateBackend.java:136-137`), and heap timers are snapshotted by Flink's
    timer service into raw keyed streams, independent of the keyed backend handle. A RocksDB
    job configured with `state.backend.rocksdb.timer-service.factory=HEAP` therefore migrates
    timers for free. With the default `ROCKSDB` factory, timers are priority-queue states
    inside the canonical keyed section, and import must materialize them into the heap queues
    this backend creates.
11. Serializers: on import, the savepoint itself supplies them - the canonical stream's
    serialization proxy carries `StateMetaInfoSnapshot`s per state, and
    `FullSnapshotRestoreOperation` exposes them. On export, the exporter must WRITE that
    proxy, and our pointer carries no serializer snapshots today. DESIGN-GAP-PLAN.md Phase 3
    (pointer VERSION 3 with `StateMetaInfoSnapshot`s) is therefore a hard prerequisite for
    export, and no prerequisite at all for import.
12. `supportsNoClaimRestoreMode()` is false (pinned). Flink's default recovery claim mode is
    NO_CLAIM, so a user's first migration attempt fails upfront unless they pass CLAIM. This
    is a documentation and error-message problem, and one optional follow-up (section 4 step
    7).
13. The state-processor-api shortcut is closed: it drives the synchronous
    `createKeyedStateBackend` plus `getKeys` path, which this backend refuses by design. It
    can neither read our checkpoints nor write with our backend. (It could still read a
    RocksDB savepoint, but that direction is better served by native import, section 4.)
14. Cobble is the reference implementation for import:
    `cobble-state/src/main/java/io/cobble/flink/state/CanonicalSavepointRestoreOperation.java`
    (781 lines, read it before writing ours). It runs two phases. Phase 1 reads every meta
    info snapshot from every handle and validates before one row is written: a state name
    seen in several handles must agree on kind and serializers (`resolveSchemaCompatibility`,
    error naming state, role and outcome), and priority-queue metas must carry their element
    serializer. Phase 2 re-opens the streams through `FullSnapshotRestoreOperation` and
    writes rows, wrapping any malformed bytes in an error naming state, key group and role,
    and cross-checking each entry's serialized key-group prefix against the iterator's key
    group. Two format details it documents: canonical list bytes are exactly
    `ListDelimitedSerializer` bytes (Cobble appends its own trailing delimiter on import;
    after this plan's phase 1 we import them verbatim), and real RocksDB savepoints can leave
    stray serializer bytes after a present-null map value's isNull marker, which the read
    path must tolerate. Its cross-backend test
    (`CobbleCanonicalCrossBackendTest.java`, same repo) starts no MiniCluster: it builds the
    RocksDB and heap backends directly in-test to produce and consume savepoint handles.

## 2. The shape of migration when this plan is done

RocksDB to SlateDB: take a canonical savepoint on the RocksDB job (`flink stop
--savepoint-format canonical` or `flink savepoint --format canonical`); change the job to be
async-capable (`enableAsyncState()` on keyed DataStream operators; for SQL,
`table.exec.async-state.enabled` plus an operator set the matrix marks PASS); switch
`state.backend.type` to slatedb; restore with claim mode CLAIM. Copy the savepoint first if
you want to keep it, because CLAIM lets Flink delete it once subsumed.

SlateDB to RocksDB: run the offline exporter against a retained SlateDB checkpoint to produce
a canonical savepoint directory, then start the RocksDB job from it. In-job export stays
impossible until Flink fills in its `"Not supported yet."` (fact 2); the plan files the
upstream issue but does not wait for it.

## 3. Phase 1: decide the list format, then lock it with vectors

Do this first because phase 2's list handling depends on it.

1. Recommended: switch `SlateDbListState` to the `ListDelimitedSerializer` format outright.
   Import and export of lists become byte-verbatim; the executor's LIST_ADD read-modify-write
   becomes concatenate-with-delimiter instead of decode-reencode. This breaks any existing
   SlateDB checkpoint containing list state; this is a PoC, so note the break in README and
   move on. The alternative (keep count-prefixed, transcode both directions using the element
   serializer from the savepoint proxy) is more code in the hot path of both migrations and
   buys nothing except old-checkpoint compatibility; take it only if told to.
2. Update the LIST_ADD and LIST_ADD_ALL paths in `SlateDbStateExecutor` for the new format,
   run `SlateDbBackendJobTest` (its list state is arithmetic-checked) and the full
   `run-tests.sh`.
3. New JUnit `SlateDbCanonicalFormatVectorsTest` (surefire), the byte-level ground truth for
   everything later:
   - list round-trip through `ListDelimitedSerializer`: empty list, one element, elements
     whose serialized bytes contain the delimiter byte, a 10k-element list;
   - map value null flag: serialize null and non-null with our writer and with RocksDB's
     null-sensitive serialization (flink-statebackend-rocksdb test dependency, section 6),
     assert byte equality or write the one-byte transcode and pin it;
   - key splice: for both key-group widths (maxParallelism 128 and 129), build a canonical
     composite key with `CompositeKeySerializationUtils` and our key with `SlateDbKeyEncoder`
     for the same (kg, key, ns, userKey), assert they differ by exactly the two state-id
     bytes at the expected offset, fixed and variable-length key serializers both.

### Outcome (2026-08-15): format switched, vectors green, no regressions.

Took the recommended path. `SlateDbListState` now writes and reads list state in Flink's own
`ListDelimitedSerializer` format instead of the old count-prefixed one (step 1).
`serializeValue` and `deserializeValue` (`SlateDbListState.java:57-66`) each build a fresh
`ListDelimitedSerializer` per call instead of sharing one - it keeps scratch buffers as mutable
instance fields, and the executor calls in from multiple threads. LIST_ADD and LIST_ADD_ALL
(step 2) no longer decode the list, append, and re-encode it. A new method, `appendSerialized`
(`SlateDbListState.java:69-82`, declared on a new interface `SlateDbListTable`), splices the new
elements' own encoding onto the existing blob with one delimiter byte between them - safe only
because the canonical format has no whole-list envelope. `SlateDbStateExecutor` picks the target
list state through a new `listTable` helper (`SlateDbStateExecutor.java:863`), the same way it
already picks map states for MAP_PUT_ALL.

Two edge cases turned up while designing the splice, not while debugging it afterward. An empty
append must return the input byte-for-byte - splicing a delimiter in first would leave a
dangling byte that corrupts the next real append. An append onto an absent or empty blob must
return the new elements' own encoding directly - a leading delimiter there would read back as an
empty first element. Both are guarded in `appendSerialized` and both are pinned in the vectors
test below.

`SlateDbCanonicalFormatVectorsTest`, step 3, ten cases, all against the real production classes
through same-package casts rather than reimplemented logic. List: round-trip against
`ListDelimitedSerializer` at the byte level, an empty list, the splice against a from-scratch
re-encoding, the two edge cases above, a value whose own bytes contain the delimiter character
(safe - the reader is serializer-driven, never delimiter-driven), a 10,000-element list. Map:
`SlateDbMapState`'s null-flag layout against RocksDB's `serializeValueNullSensitive`
(`AbstractRocksDBState.java:175-183`, flink-statebackend-rocksdb 2.3.0 - reproduced inline, since
the real method is package-private and unreachable even with the dependency on the classpath) -
byte-identical for both a present and an absent value. Fact 7 is resolved: no transcode needed
for map values in either direction. Key: both key-group widths (128 and 129), and both a
fixed-length key serializer (Int/Long) and a variable-length one (String/String) -
`SlateDbKeyEncoder`'s output against `CompositeKeySerializationUtils`'s own canonical key,
differing by exactly the two spliced state-id bytes fact 5 already predicted.

Verification: the vectors test alone (10/10), the full JUnit suite (`mvn test`, 15 suites, 130
tests, 0 failures), and a full `PARALLEL=3 ./run-tests.sh` (ALL TEST SUITES PASSED). The one
failure inside that run, `SlateDbRetainedCheckpointRaceTest`, matched the known-failures
allowlist - COVERAGE-FOLLOWUP-PLAN.md's retained-checkpoint race, unrelated to this change. The
`flink-statebackend-rocksdb` test dependency moved up from Phase 4 into scope now, ahead of
schedule, since this step's own map vector needed it. README §15.7e records the breaking change:
a SlateDB checkpoint or savepoint written before this switch, and containing list state, does
not read back after it.

Regressions: none.

## 4. Phase 2: canonical import (RocksDB to SlateDB)

New class `SlateDbCanonicalImporter` in the main module, invoked from `SlateDbResource.open`.

1. Detection: in the handle loop (`SlateDbResource.java:234`), branch on
   `handle instanceof KeyGroupsStateHandle`. All-or-nothing: if any handle is canonical, all
   must be (mixed collections cannot happen from one restore point; refuse them the way
   Cobble's `rejectsMixOfCanonicalAndNativeRestoreHandles` does, with a message saying what
   arrived). The existing foreign-handle refusal stays for everything else (a NATIVE-format
   RocksDB savepoint handle must keep failing with the current clear message).
2. Parse with `FullSnapshotRestoreOperation` (constructor takes the key-group range, the
   classloader, the handles; both RocksDB's full restore and Cobble's fact-14 operation are
   reference consumers). It handles the proxy header, per-state meta info, and compression.
   Do not hand-parse anything. Copy Cobble's two-phase shape: phase 1 walks all handles'
   meta infos only and validates (one state name across several handles - a scale-in restore
   hands several - must agree on kind and serializers; PRIORITY_QUEUE metas must carry their
   element serializer), then phase 2 re-opens the streams and writes rows.
3. For each state in the proxy: mint a state id (same `stateIdFor` idiom the backend uses),
   remember name to id; for PRIORITY_QUEUE meta infos, do not write to SlateDB - collect
   entries into an in-memory stash (name to list of element bytes plus the restored element
   serializer), see step 6.
4. For each `KeyGroupEntry`: cross-check the entry's serialized key-group prefix against the
   iterator's key group (Cobble does; it catches handle corruption for the price of two
   bytes), then transcode the key per fact 5 (insert state-id bytes after the key-group
   prefix), value verbatim (lists too, after phase 1's switch; present-null map values may
   carry trailing bytes after the null marker per fact 14 - import them verbatim and make
   sure our map read path ignores the tail). Batch into `WriteBatch`es of a few thousand
   entries, write, and `flushWithOptions` at the end. Skip nothing silently: an entry whose
   kvStateId maps to no parsed meta info is an exception naming the state, and any
   malformed-bytes failure wraps into an error naming state, key group and role, Cobble's
   `malformedEntry` style. On any import failure, delete the fresh generation directory
   before rethrowing, so a half-imported DB never survives to be adopted by a retry.
5. Hand the minted name-to-id map to the same field `getRestoredStateIds()` feeds today, so
   the first checkpoint after import persists it and later restores are ordinary pointer
   restores.
6. Timer stash: add a small holder on `SlateDbKeyedStateBackend`; when `create(stateName,
   serializer)` (line 409) finds stashed elements for that name, deserialize with the
   savepoint's element serializer and bulk-add into the fresh heap queue before returning it.
   That is the `ROCKSDB`-factory timer path; the `HEAP`-factory path needs nothing (fact 10).
7. Claim mode. Keep `supportsNoClaimRestoreMode()` false. Extend the message users hit under
   NO_CLAIM so it says canonical imports must run with claim mode CLAIM and why (DESIGN-GAP-
   PLAN.md Phase 4 owns the error-taxonomy wording; coordinate, do not duplicate). Optional,
   timeboxed to half a day: find whether the builder can see the recovery claim mode at
   restore time (ForSt's V2 test parameterizes restore modes; start from how its backend
   learns the mode). If yes, returning true and refusing only pointer-restores under NO_CLAIM
   is the better end state; if it does not fall out quickly, record what was found and leave
   the capability false.
8. Rescale falls out: Flink assigns each subtask the canonical handles intersecting its
   key-group range, and `FullSnapshotRestoreOperation` iterates key groups; write only groups
   inside our range (scale-out hands us a handle with extra groups; skip them by range, and
   count what was skipped into the log line).

### Outcome (2026-08-15): import built and verified; two pins updated; 133 tests green.

`SlateDbCanonicalImporter` is done and wired into `SlateDbResource.open`. A RocksDB canonical
savepoint restores into SlateDB across all five state kinds, both timer-factory queues via
`create()`'s stash, and a two-handle scale-in. `SlateDbCanonicalCrossBackendTest` (3 tests, no
MiniCluster, modeled on Cobble's own) passes for all three: all-kinds restore, timer restore, and
scale-in. It also probes the present-null-map-row-with-trailing-bytes case directly against
`SlateDbMapState.deserializeValue`, which already tolerates it with no code change.

Building this test found one real bug, in the test's own harness rather than the importer: the
`StateExecutionController` wiring, copied from `SlateDbStateTestBase`, hardcodes `maxParallelism`
to 1 - correct for that harness's single key group, wrong here at sixteen. Every read resolved to
key group 0 regardless of key, so every state came back empty. Fixed by passing `NUM_KEY_GROUPS`
instead.

`SlateDbPinnedLimitsTest` gained a new check, `canonicalImportUnderNoClaimFails`: a real
synchronous RocksDB job produces a canonical savepoint, and restoring it into SlateDB under
NO_CLAIM fails with the same message the ordinary-checkpoint case already carries, which already
names CLAIM mode as the fix. `canonicalSavepointFails` gained a comment: it pins export refusal
only, Phase 2 does not touch it, and it stays until the exporter (Phase 3, not built) or an
upstream fix lands - no issue is filed yet, so there is nothing to link.

Full suite: 133 tests, 0 failures. Not done, and out of this scope: Phase 4 steps 3-5 (MiniCluster
migration tests, SQL leg), the exporter (Phase 3, gated on DESIGN-GAP-PLAN.md Phase 3), the
upstream issue, and the rest of step 7 (COVERAGE-GAP-PLAN.md's ledger row, README §15.5).

## 5. Phase 3: the offline exporter (SlateDB to RocksDB)

Gated on DESIGN-GAP-PLAN.md Phase 3 (serializer snapshots in the pointer). If that has not
landed, stop after phase 2 plus tests and say so in the summary; do not build a half-exporter.

New tool `SlateDbCanonicalSavepointExporter` (main module, a `main()` like
`SlateDbStateTool`'s design in DESIGN-GAP-PLAN.md Phase 6; fold them together if Phase 6
already produced the tool skeleton).

1. Input: a retained Flink checkpoint directory (`chk-N` with `_metadata`); output: a fresh
   directory that is a canonical savepoint.
2. Load `_metadata` with `org.apache.flink.runtime.checkpoint.Checkpoints
   .loadCheckpointMetadata`, walk operator states. Copy operator state and raw keyed state
   through unchanged, rewriting their stream handles into files under the output directory
   (raw keyed streams are where heap timers live, fact 10 - copying them is what migrates
   timers). Replace each subtask's managed keyed handle (our pointer) as follows.
3. For one pointer: open a `DbReader` at its slate checkpoint (the same pinned-read pattern
   `SlateDbResource` uses for scan-copy), scan the subtask's key-group range in order (our
   layout is already key-group-major, fact 5), and expose the scan as a
   `KeyValueStateIterator`: strip the two state-id bytes from each key, group runs of equal
   state id into `kvStateId` transitions, values verbatim. Feed `FullSnapshotAsyncWriter`
   with a `FullSnapshotResources` whose meta-info snapshots come from the pointer's VERSION 3
   metadata. The result is a `KeyGroupsStateHandle` per subtask in exactly the format
   `FullSnapshotRestoreOperation` reads - round-tripping through Flink's own writer and
   reader is the correctness argument.
4. States present in the DB but absent from the pointer metadata (pre-VERSION-3 checkpoints)
   are a loud failure listing the state names, never a partial export.
5. Write the new `_metadata` (mirror how Flink serializes what `loadCheckpointMetadata`
   returned; verify the writer entry point against a HashMap-backend savepoint produced by a
   toy job before trusting it on ours).
6. File the upstream issue for fact 2 (async backends and canonical savepoints, the
   `"Not supported yet."` throw), link it from README §15.5 and the matrix notes. The
   exporter is the workaround either way; an upstream fix later would let `snapshot()` serve
   canonical directly using the same iterator code.

## 6. Phase 4: tests

Dependency: `flink-statebackend-rocksdb` 2.3.0, test scope, then regenerate `cp.txt`
(TEST-PLAN.md §3). RocksDB's JNI jar is multi-platform and coexists with our native library
in one JVM; keep the 2-second dyld pause from `run-tests.sh` between launches anyway.

1. `SlateDbCanonicalFormatVectorsTest` - phase 1 step 3, surefire.
2. `SlateDbCanonicalCrossBackendTest` (JUnit, surefire), modeled on Cobble's
   `CobbleCanonicalCrossBackendTest.java` (fact 14): no MiniCluster. Build an
   `EmbeddedRocksDBStateBackend` keyed backend directly in-test, write all five kinds plus a
   timer priority queue, produce a canonical savepoint by driving the sync path manually
   (`StreamOperatorStateHandler.prepareCanonicalSavepoint` plus `SnapshotStrategyRunner`,
   fact 2), and hand the resulting `KeyGroupsSavepointStateHandle` to a SlateDB backend built
   on COVERAGE-GAP-PLAN.md's phase 1 harness. Verify per kind; read timers back through
   `create()`; include a present-null map row with trailing bytes after the null marker; and
   a scale-in variant handing two handles to one backend, which is what exercises the
   cross-handle validation. Once phase 3 lands, add the closure leg: export a SlateDB
   checkpoint, restore it into a directly-built RocksDB backend and a heap backend, have
   RocksDB produce a canonical savepoint of its own, and import that back (the shape of
   Cobble's `cobbleSavepointRoundTripThroughRocksDB`).
3. `SlateDbRocksToSlateMigrationTest` (main, MiniCluster, joins `run-tests.sh`):
   - Leg 1: RocksDB (`EmbeddedRocksDBStateBackend`), synchronous operators, explicit
     `.uid()` on every stateful operator, maxParallelism pinned to 128. State: all five kinds
     arithmetically linked (borrow the `SlateDbBackendJobTest` operator), one TTL value
     state, one event-time and one processing-time timer per key,
     `state.backend.rocksdb.timer-service.factory: ROCKSDB`. Run past a checkpoint, stop
     with a CANONICAL savepoint (`stopWithSavepoint(..., SavepointFormatType.CANONICAL)`).
   - Leg 2: identical pipeline plus `enableAsyncState()`, SlateDB backend, restore from the
     savepoint with claim mode CLAIM (copy the savepoint directory first; CLAIM may delete
     it). Assert: every counter continues above where leg 1 stopped, map iteration crosses
     the 128-entry page, the TTL state's age proves its write timestamp crossed the
     migration, both timers fire exactly once per key.
   - Leg 2b: restore the same savepoint copy at doubled parallelism (canonical rescale).
   - Leg 2c: rerun legs 1 and 2 with the HEAP timer factory (the raw-stream timer path).
   - Leg 2d (negative): take a NATIVE-format savepoint from a RocksDB job, point SlateDB at
     it, assert the existing clear refusal, not a garbled parse.
4. `SlateDbSlateToRocksMigrationTest` (main; only when phase 3 built): leg 1 SlateDB async
   job to a retained checkpoint; run the exporter; leg 2 RocksDB synchronous job restores the
   produced savepoint and continues, same arithmetic assertions; leg 2b HashMap backend
   restores the same savepoint (one extra restore, near-free, proves the output is not
   RocksDB-specific).
5. SQL leg, empirical: `agg_basic`'s query run synchronously on RocksDB, canonical savepoint,
   restored async on SlateDB. Whether sync `GroupAggFunction` and async
   `AsyncStateGroupAggFunction` share state names and layouts is unknown; this leg answers
   it. Record the outcome as a new note in `SQL-SUPPORT-MATRIX.md` either way - "SQL jobs
   migrate" or "SQL jobs do not migrate because the operators disagree on state names" are
   both publishable answers.
6. Pins updated, not deleted: `canonicalSavepointFails` stays as long as fact 2 holds (add a
   comment pointing at the exporter and the upstream issue); `noClaimRestoreFails` gains the
   canonical-import-needs-CLAIM assertion once phase 2's message lands. Import flips nothing:
   it adds `SlateDbRocksToSlateMigrationTest` as the positive case.
7. Registration: mains into `run-tests.sh` (slowest last), the two JUnit suites into surefire
   includes, and update COVERAGE-GAP-PLAN.md's ledger row for the canonical family to point
   here.

### Outcome (2026-08-15): migration tests built and independently verified; SQL leg empirically migrates; exporter still out of scope.

Step 2 grew a fourth case beyond Phase 2's three:
`isCanonicalRestoreRejectsMixOfCanonicalAndNonCanonicalHandles` builds a real
`KeyGroupsSavepointStateHandle` (canonical) and a real `KeyGroupsStateHandle` (the shape
`SlateDbCheckpointPointer#toKeyedStateHandle` actually produces, not a mock), hands both to
`SlateDbCanonicalImporter.isCanonicalRestore`, and asserts the `FlinkRuntimeException` names both
class sets and tells the caller to restart from a single source. `SlateDbCanonicalCrossBackendTest`
is now 4 tests, modeled on Cobble's `rejectsMixOfCanonicalAndNativeRestoreHandles`.

Step 3, `SlateDbRocksToSlateMigrationTest`, runs every leg the plan calls for: leg 1 (RocksDB,
sync, `ROCKSDB` timer factory) checkpoints and takes a CANONICAL savepoint; leg 2 restores it into
SlateDB async at the same parallelism; leg 2b restores the same savepoint copy at doubled
parallelism; leg 2c reruns legs 1 and 2 with the `HEAP` timer factory; leg 2d takes a NATIVE
savepoint and confirms SlateDB refuses it with the existing clear message, not a garbled parse.
Every leg checks all five state kinds, TTL age, and both timer kinds' fire counts per key. Run
directly (not just compiled): 208 checks, 0 failures.

Step 5, the SQL leg, ran as `SlateDbSqlMigrationTest`: `agg_basic` on RocksDB with the synchronous
`GroupAggFunction`, a canonical savepoint partway through a bounded 100,000-row sequence, restored
under `RECOVERY_CLAIM_MODE=CLAIM` into SlateDB running the async `AsyncStateGroupAggFunction`. Run
directly: leg 2's per-key counts started strictly above where leg 1 stopped and finished at the
exact expected totals for all seven keys - `RESULT: SQL jobs migrate`. Both operators name their
accumulator state `accState`, sync using the v1 `ValueStateDescriptor` and async the v2 one; that
match is the likely reason the restore lines up, though this run does not prove it, since it never
tried a query shaped so the two operators would disagree on a state name. Recorded in
`SQL-SUPPORT-MATRIX.md`'s Notes section either way, per step 5's instruction.

Step 4, `SlateDbSlateToRocksMigrationTest`, stays unbuilt: Phase 3 (the offline exporter) is
gated on DESIGN-GAP-PLAN.md Phase 3's serializer-snapshot work, which has not landed, and step 4
only runs once Phase 3 does.

Step 6's pin work landed already in Phase 2's outcome: `canonicalSavepointFails`'s comment and
`noClaimRestoreFails`'s canonical-import assertion. Import now has its positive MiniCluster case in
`SlateDbRocksToSlateMigrationTest`, so nothing there flips.

Step 7's registration: both mains (`SlateDbSqlMigrationTest`, `SlateDbRocksToSlateMigrationTest`)
are in `run-tests.sh`'s `MAIN_LOOP_SUITES`, placed before `SlateDbSqlMatrixTest`.
`SlateDbCanonicalCrossBackendTest.java` was already an explicit Surefire include (pom.xml, tagged
"Phase 4 step 2"), so its new fourth test needed no pom.xml change - confirmed by a direct run (4/4
passing). COVERAGE-GAP-PLAN.md's ledger row for the canonical family now names these three tests
directly and no longer claims the exporter was built.

Not done, and out of this scope: the exporter (Phase 3, gated as above) and the upstream issue for
the async canonical export block. No draft exists yet for that issue specifically; filing upstream
is never autonomous, and drafting it is Phase 3's own step 6, which Phase 3 being gated also defers.

## 7. Acceptance

- [x] Phase 1 format decision made, vectors green, full existing suite still green. See
      section 3's Outcome.
- [x] A RocksDB job's canonical savepoint restores into SlateDB with all five kinds, TTL,
      and timers under both timer factories, at same and doubled parallelism. See section 6's
      Outcome: `SlateDbRocksToSlateMigrationTest` run directly, 208 checks, 0 failures.
- [x] The harness-level cross-backend suite passes, including the present-null-with-trailing-
      bytes row and the two-handle scale-in variant. See section 4's Outcome.
- [x] NATIVE-format and mixed handles still refused with clear messages. See section 6's
      Outcome: leg 2d and `isCanonicalRestoreRejectsMixOfCanonicalAndNonCanonicalHandles`.
- [x] Import under NO_CLAIM fails with a message that names CLAIM as the fix. See section 4's
      Outcome.
- [ ] Exporter (if built): SlateDB checkpoint to canonical savepoint restored by both
      RocksDB and HashMap backends; pre-VERSION-3 checkpoints fail loudly.
- [x] SQL migration outcome recorded in the matrix notes. See section 6's Outcome:
      `SlateDbSqlMigrationTest` run directly - `RESULT: SQL jobs migrate`.
- [ ] Upstream issue filed and linked for the async canonical export block.
- [x] Everything registered; docs touched: README §15.5 sentence on migration, the two pins'
      comments, COVERAGE-GAP-PLAN.md ledger row.

## Traps

- CLAIM mode consumes the restore point: tests must copy the savepoint directory before
  restoring if they reuse it across legs.
- Default claim mode is NO_CLAIM; every restore in these tests sets CLAIM explicitly
  (`StateRecoveryOptions.RESTORE_MODE`, value `RecoveryClaimMode.CLAIM`).
- maxParallelism must be identical across every leg (set 128 explicitly); it also decides
  the key-group prefix width in both key formats.
- `.uid()` on every stateful operator in every migration test; without it a restore
  quietly maps nothing.
- Two native libraries (rocksdbjni and slatedb_uniffi) load into the test JVMs; first RocksDB
  load is slow, so keep test timeouts generous and keep the dyld pause between JVM launches.
- Regenerate `cp.txt` after adding the RocksDB dependency or the mains will not find it.
- Do not hand-parse canonical streams anywhere; `FullSnapshotRestoreOperation` and
  `FullSnapshotAsyncWriter` are the format. If something looks missing, read how RocksDB's
  full restore uses them before writing bytes.
- zsh: quote globs; `cd` does not persist between tool calls.
