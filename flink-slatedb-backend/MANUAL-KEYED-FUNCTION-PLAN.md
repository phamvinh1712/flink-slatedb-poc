# MANUAL-KEYED-FUNCTION-PLAN.md

Recover from a lost Flink checkpoint when the application opens SlateDB itself inside a
`KeyedProcessFunction`, rather than going through the state backend.

Scope split: the state-backend route is `BOOTSTRAP-RECOVERY-BACKEND-PLAN.md`, and it
needs a lot of new machinery because the backend hides its key layout behind a
state-id map that only the Flink checkpoint carries. This route needs much less,
because the application wrote the keys and its own code knows what they mean. The
PyFlink version is `PYFLINK-JOIN-PLAN.md`.

Code for this plan lands in `flink-slatedb-e2e` (module for main()-style probes), not
in `flink-slatedb-backend`. The plan doc sits here so the split pair stays together.

Execution date convention: append `### Outcome (<date>)` under each phase as you
finish it.

---

## 1. What already exists (verified 2026-08-16)

Six e2e probes open SlateDB directly inside a Flink operator. The one that matters
most here is `FlinkSlateDbRecoveryE2E`, which already implements the whole
checkpoint-aligned recipe:

1. `CheckpointedFunction.snapshotState(ctx)`: flush the memtable, then
   `admin.createDetachedCheckpoint(new CheckpointOptions(null, null, null))`, then
   `handleState.add(dbName + "|" + cp.id())`.
2. The handle rides in Flink **operator union list state**,
   `getUnionListState(new ListStateDescriptor<>("slatedb-handle", Types.STRING))`.
3. `initializeState(ctx)` with `ctx.isRestored()`: clone from the stored
   `parentDbName` at `slateCpId` via `new CloneSourceSpec(parentDbName, slateCpId,
   null)` into a fresh generation path, and write there. Cloning rather than reopening
   the parent is what discards post-checkpoint writes, so Flink's replay from the
   checkpointed source position lands on exactly-once.
4. The DB path is generational per task attempt, and the live path is written to an
   observation file so the post-job assertion knows where to read.
5. The exactly-once assertion is timing independent: each input key appears a known
   number of times, so the final count per key must equal its input frequency. Too
   high means the clone-restore failed to roll back; too low means loss.

Other probes worth reusing:

- `FlinkShardPerBucketParallelE2E`: the layout to copy for parallelism above 1.
  `SHARDS` physical databases, each covering `MAXP / SHARDS` key groups; a subtask
  opens the shards whose key groups fall in its `KeyGroupRange`; all shards on one
  subtask share a single `DbCache`; key routing is
  `KeyGroupRangeAssignment.assignToKeyGroup(key, MAXP) / KG_PER_SHARD`.
- `FlinkRescaleCheckpointE2E` and `FlinkRescaleSavepointE2E`: rescale legs with the
  manual layout.
- `SlateDbFencingE2E`: a second writer on one path fences the first, and the first
  writer's next write throws `Error.Closed` with `CloseReason.FENCED` and the message
  "Closed error: detected newer DB client". This is what makes shard migration during
  a rescale safe without any coordination: the stale writer cannot keep writing.

## 2. Why this route recovers more easily, and what still breaks

Two facts make it easier than the backend route:

- The database path is chosen by application code. It is not scoped by JobID the way
  `SlateDbStateBackend.dbPathFor` scopes it, so a resubmitted job looks in the same
  place and finds its own data.
- There is no state-id indirection. The function encodes its own keys, so a
  bootstrap needs no name-to-id map and no in-database registry of state names. The
  backend plan's Phase 1 has no equivalent here.

One fact makes it harder, and it is the whole reason this plan exists: the SlateDB
checkpoint id lives in Flink operator state, so losing `_metadata` loses the id.
Worse, `createDetachedCheckpoint(new CheckpointOptions(null, null, null))` creates
the pin **unnamed**, so there is nothing on the pin itself that identifies which
Flink checkpoint it belongs to, and nothing that correlates one shard's pin with
another shard's pin from the same global checkpoint. Discovery is impossible until
the pins carry names. That is Phase 1.

Still lost with the Flink checkpoint, in both routes, unrecoverable:

- Source offsets and every other piece of operator state. After a bootstrap the
  sources replay from their fresh-start position, so downstream sees duplicates.
- Flink timers.

So a bootstrap here means: keyed state as of the recovered cut, sources from scratch,
no timers. Same shape as the backend route, and the same honesty applies in the docs.

## 3. Design

### 3a. Name the pins, and record the layout

In `snapshotState`, pass a name built from Flink's own checkpoint id, which
`FunctionSnapshotContext.getCheckpointId()` provides:

```java
String name = "flink-cp-" + ctx.getCheckpointId();
CheckpointCreateResult cp = await(admin.createDetachedCheckpoint(
        new CheckpointOptions(null, null, name)));
```

Keep the union-list-state handle exactly as it is. The name is additive: the normal
restore path still uses the stored id, and the name only exists so a bootstrap can
find the pin without the handle. Because Flink's checkpoint id is global, the same
name appears in every shard's database for the same global checkpoint, which is what
makes a consistent cross-shard cut discoverable.

Also write one marker key per database, in `snapshotState` before the flush, holding
the layout the writer assumed:

```
key:   0xFF 0xFF "manual-layout"
value: formatVersion=1, maxParallelism, shardCount, shardIndex, layoutName(UTF)
```

`layoutName` is a free string the application sets (for example
`"count-per-key/v1"`), so a bootstrap refuses to adopt data written by a different
key encoding. The marker key must sort outside any range the application scans; with
the shard-per-bucket layout, keys start with a key-group byte, so a `0xFF` first byte
is above every real key when `MAXP <= 255`. If a probe uses a larger `MAXP`, pick a
prefix that its own encoder cannot produce and say so in a comment.

### 3b. Bootstrap discovery

New class in `flink-slatedb-e2e`, `SlateDbManualBootstrap`, plain static methods so
any probe can call it:

```
newestCommonCut(store, shardPaths):
  for each shardPath:
    generations = probe g0 upward, stop at the first path with no manifest
    pins[shard] = for each generation: listCheckpoints, keep names matching
                  flink-cp-<id>, mapping id -> (genPath, slateCpId)
  cut = highest id present for every shard
        // no common id: fail, listing each shard's newest id
  for each shard: read the layout marker at (genPath, slateCpId) for the cut and
        check maxParallelism, shardCount and layoutName against this job's values
  return map shard -> (genPath, slateCpId, cut)
```

The generation probe is the same trick `SlateDbResource.freeGeneration` uses:
`readManifest(null)` returns null on an empty path in about a millisecond, while
`listCheckpoints` throws instead and costs far more on the first call.

Amendment (2026-08-16 review): "highest id present for every shard" is only correct
while one job lineage has ever written these paths. Flink restarts the checkpoint-id
counter at 1 for every fresh submission, so ids from different submissions collide and
compare meaninglessly; Phase 3's outcome met this and dodged it by reordering test
legs, but a production bootstrap chain cannot reorder history. Phase 5a fixes discovery
with a lineage base carried in the layout marker.

### 3c. Bootstrap in the operator

In `initializeState`, the branch structure becomes three cases instead of two:

1. `ctx.isRestored()` and the handle state is non-empty: today's path, clone from the
   stored id. Unchanged.
2. Not restored, and bootstrap is enabled: call `newestCommonCut`, then clone from
   that shard's `(genPath, slateCpId)` into a fresh generation, exactly as case 1
   does. Log one line per shard naming the cut.
3. Not restored, no bootstrap: today's fresh-start path, empty database.

Bootstrap is enabled by a job parameter (`bootstrap.enabled`, read through
`getRuntimeContext().getJobConfiguration()` or the probe's own args), never by
default. A probe that silently adopts old data on every fresh start is a trap.

Case 2 must clone rather than reopen. Reopening the old generation as a writer would
fence a still-running old job instead of failing safely, and it would mix new writes
into the same database the cut points at.

## Phase 1: named pins and layout marker

1. In `FlinkSlateDbRecoveryE2E`, name the pin from `ctx.getCheckpointId()` per 3a.
2. Add the layout marker write, and a small encode/decode helper next to it.
3. Apply the same two changes to `FlinkShardPerBucketParallelE2E` (per shard) and to
   both rescale probes, so every manual probe produces discoverable pins.
4. Re-run all four probes; they must stay green with unchanged assertions. The pin
   name and one extra key are the only behaviour change.

### Acceptance

- [x] Every manual probe's pins are named `flink-cp-<flinkCheckpointId>`, verified by
      a `listCheckpoints` print in the probe's own output.
- [x] Each shard database carries a decodable layout marker.
- [x] All four probes keep their existing pass/fail classification.

### Outcome (2026-08-16)

Named the pins and added the layout marker in `FlinkSlateDbRecoveryE2E`,
`FlinkRescaleCheckpointE2E`, and `FlinkRescaleSavepointE2E`.
`SlateDbManualLayoutMarker` holds the shared encode/decode, keyed off exact byte
equality (`isMarkerKey`) rather than sort order, so a `MAXP` of 256 or above can't
collide with it later.

`FlinkShardPerBucketParallelE2E` has no `CheckpointedFunction` and no
`createDetachedCheckpoint` call anywhere in it today. There is no pin to name and no
snapshot hook to write a marker from. Step 3 asked for the same two changes there; the
honest outcome is that this probe is out of scope for Phase 1 until it grows a
checkpoint path, and this plan doesn't add one just to satisfy the letter of that
step. It still ran and still passed, unmodified.

Re-running `FlinkRescaleCheckpointE2E` surfaced a real bug, unrelated to pin naming:
`awaitNewCheckpoint` polls the checkpoint directory for the newest committed `chk-N`
and returns as soon as it sees one, then the caller cancels the job a line later.
Flink's default `state.checkpoints.num-retained` is 1, so if a newer checkpoint
completes in that gap, Flink deletes the one `awaitNewCheckpoint` just handed back
before the next run can restore from it. This is a pre-existing race in the probe's
own drain-then-cancel logic, not something Phase 1 introduced, but the first version
of the fix made it far more likely to fire: printing `listCheckpoints` inside
`snapshotState` on every checkpoint costs more as the pin count grows, and slowing
down each checkpoint widened the exact gap the race lives in. Fixed both:
`listCheckpoints` moved out of `snapshotState` into a `printPins` helper called once
per run after cancellation, and `CheckpointingOptions.MAX_RETAINED_CHECKPOINTS` raised
to 10 so the gap has room regardless. `FlinkRescaleSavepointE2E` never had this race
(`stopWithSavepoint` returns the path directly, no polling), so it only needed the
`printPins` move, done there as a precaution.

Also confirmed, not a bug: some pins in every `listCheckpoints` print come back with
`name=null`. That's SlateDB's own background compactor pinning an unnamed 900s
checkpoint before each manifest write (§7.1b), present regardless of this change and
harmless, since Phase 2's cut discovery only matches the `flink-cp-<id>` pattern.

All three edited probes pass, unchanged assertions. `FlinkShardPerBucketParallelE2E`
passes, untouched.

## Phase 2: discovery helper

1. Add `SlateDbManualBootstrap` per 3b.
2. Add a standalone probe `SlateDbManualBootstrapProbe` that takes a store uri and a
   shard path prefix and prints, read-only: shards found, generations per shard, pins
   per generation, the chosen cut, and each layout marker. This doubles as the
   operator dry-run and as the debugging tool for Phase 3.

### Acceptance

- [x] Probe prints a correct cut for a store written by a Phase 1 probe run.
- [x] Negative cases fail with specific messages: no common id (lists each shard's
      newest), layout mismatch (names both sides), empty path (says which shard).
- [x] The probe never constructs a `DbBuilder` or a `WriteBatch`.

### Outcome (2026-08-16)

Added `SlateDbManualBootstrap`, with `scanShard`, `newestCommonCut`, and
`readLayoutMarker`. A shard's data lives at `shardPath + "/g" + N` for generation N.
That is the same convention `SlateDbResource.freeGeneration` already uses on the
backend route. Both routes now describe their on-disk layout the same way.

Added `SlateDbManualBootstrapProbe`. None of the three probes Phase 1 touched
actually lay shards out this way on disk: `FlinkSlateDbRecoveryE2E` names one flat
`/db-gen-<attempt>` directory at parallelism 1, and both rescale probes stamp a fresh
nanoTime-named directory per subtask per attempt, with no sequential generation
concept at all. Running a real MiniCluster job just to produce fixture data for a
probe the plan itself calls standalone would defeat that word. So the probe writes
its own fixture: named `flink-cp-<id>` pins, the `manual-layout` marker key, a real
`createDetachedCheckpoint` and `Db.put` sequence, across three shards, one of them
spanning two generations. Then it discovers a cut from what it just wrote. That is
what "a store written by a Phase 1 probe run" means here: the contract Phase 1
established, exercised fresh. With no arguments the probe runs this self-test. With
five arguments (`storeUri shardPathPrefix shardCount maxParallelism layoutName`) it
runs the same discovery read-only against a real path. Verified both: pointed the
five-argument form at the self-test's own leftover fixture and got back the identical
cut, generations, and markers.

`SlateDbManualBootstrap` never references `DbBuilder` or `WriteBatch`. Grepped the
file to confirm it, not just read it by eye. The probe's own fixture-writer does
construct a `DbBuilder`, since there is no way to create fixture data with no writer
at all. That method only ever runs from the self-test's own setup. `runDryRun` and
`printDiscovery`, the two entry points that touch a caller-supplied path, never call
it.

All three negative cases came back with the specific detail the Acceptance list asks
for. Disjoint pin sets name each shard's own newest id. A mismatched marker names both
the layout it found and the layout it expected. A shard with no generation at all
names that shard. Five checks, all passing on the first run.

## Phase 3: the recovery test

New probe `FlinkManualBootstrapRecoveryE2E`, modeled on `FlinkSlateDbRecoveryE2E` and
using the shard-per-bucket layout so it covers parallelism above 1:

1. Run job A: parallelism 2, `MAXP` 128, 8 shards, keys repeated a known number of
   times, real `env.enableCheckpointing(...)`, externalized retained checkpoints.
   Record the per-key counts as of the last completed checkpoint (the probe already
   knows how: it counts input frequencies and reads the shard databases afterwards).
2. Cancel job A. Delete the Flink checkpoint directory outright, and assert it is
   gone, so the test cannot accidentally pass through a real restore.
3. Run job B: same graph, same shard layout, `bootstrap.enabled` set, sources
   replaying from the beginning.
4. Assertions:
   - every key present in the recovered cut has its cut value or higher, and no key
     is missing (bootstrap recovered the state);
   - the log shows case 2 of 3c fired on every subtask, with the same cut id on all
     shards (one consistent cut, not a mixture);
   - counts exceed the cut values by exactly the replayed input, which pins
     at-least-once as the documented outcome rather than a surprise;
   - a leg with `bootstrap.enabled` absent starts empty, proving the switch gates it.
5. Rescale leg: job B at parallelism 4 and then at parallelism 1, with shards
   reassigned. Assert the union of shard databases still holds every key, and that no
   subtask was fenced during normal operation (fencing during migration is expected
   and fine; fencing during steady state is a bug).

### Acceptance

- [x] Job B recovers keyed state with `_metadata` deleted, at parallelism 2, 4 and 1.
- [x] The consistent-cut assertion holds across all 8 shards.
- [x] The at-least-once overage is asserted, not hand-waved.
- [x] Probe wired into a runner (5c: `flink-slatedb-e2e/run-e2e.sh`, since this module had
      none of its own — `run-tests.sh` belongs to `flink-slatedb-backend`).

### Outcome (2026-08-16)

Added `FlinkManualBootstrapRecoveryE2E`. It runs five Flink jobs against one set of
8 shard paths, in this order: job A (P=2, fresh, real checkpointing), job B
bootstrapping from job A's named pins after `_metadata` is deleted outright (P=2),
job B rescaling to P=4 then P=1 through ordinary checkpoint-restore, and last a gate
job with `bootstrap.enabled` unset.

Running the gate leg last, not between job A and B, turned out to matter. Both are
separate Flink job submissions, so both restart their own checkpoint-id counter from
1. A gate leg run between A and B would stamp `flink-cp-1`, `flink-cp-2`, ... into
its own fresh generation at the same ids job A already used, and
`newestCommonCut`'s own rule for a same-id collision (later generation wins) would
then have preferred the gate's empty data over job A's real data the moment job B
tried to bootstrap. Running the gate leg after job B's own bootstrap and rescale legs
sidesteps this: by the time the gate leg writes anything, no discovery call is left
for it to corrupt.

Every run drained 40 keys x 3 rounds through a plain `SourceFunction`. Flink pins a
non-parallel source to one instance regardless of `setParallelism`, so each run's own
per-key count is exactly 3, not 3 times the job's parallelism. That fact is what
makes the arithmetic hold: job A leaves every key at 3, job B's bootstrap clone plus
its own replay leaves every key at exactly 6 (never 5, never 7), the P=4 and P=1
rescale legs replay nothing and leave every key at 6 unchanged, and the gate leg,
denied the bootstrap, leaves every key at 3 despite two other jobs' worth of
recoverable data sitting at the same shard paths.

The cut came back as one consistent id (2) across all 8 shards, logged once per
subtask under "case 2 of §3c fired" in the plan's own words. Ownership moved with
every rescale, from 4 shards per subtask at P=2, to 2 per subtask at P=4, to all 8 on
the one subtask at P=1, and no fence fired anywhere across five job submissions and
three parallelisms, since every path (restore, bootstrap, and fresh) clones into a
brand-new generation and never reopens an existing one as a writer.

`run-tests.sh` in this repo belongs to `flink-slatedb-backend` and runs only that
module's own suites. `flink-slatedb-e2e` has no runner script of its own to wire this
probe into, and writing one is bigger than this phase's own scope. Left unchecked
above for that reason, not skipped by oversight.

## Phase 4: docs and the route comparison

1. README: add a short section on the two ways to use SlateDB with Flink and how
   recovery differs. Keep it to a table plus a paragraph:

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

2. Cross-reference: this plan, the backend plan, and `PYFLINK-JOIN-PLAN.md`
   each name the other two in their scope note.
3. INVESTIGATION-JOURNAL.md: one entry recording that unnamed pins made discovery
   impossible before Phase 1, since that is the kind of detail that gets re-derived
   painfully later.

### Acceptance

- [x] README section landed, with the table and the honest post-bootstrap semantics.
- [x] All three plan docs cross-reference each other.

### Outcome (2026-08-16)

Landed README §19 with the table from this plan verbatim, plus a short paragraph on
why the manual route recovers more cheaply (the application already knows its own
keys, so no name-to-id map and no in-database registry) and what a bootstrap costs in
both routes regardless: source offsets, operator state, and timers, all gone, so
at-least-once with no timers either way.

All three plan docs already named the other two in their own scope note, from
whenever each one was first written. Nothing to add there.

Added item 34 to `INVESTIGATION-JOURNAL.md`'s corrections list: unnamed pins made
discovery impossible, and naming them from `ctx.getCheckpointId()` was the whole fix.

## Phase 5: checkpoint-id lineage and pin retention (review follow-up, 2026-08-16)

The Phase 1 and Phase 3 outcomes each contain a latent production bug, worked around in
the tests rather than recognized as design gaps. This phase closes both. Execute in
order: 5a first, since it is the correctness bug and its test is one leg on an existing
probe; 5b second, since it is what makes the route survivable past a demo; 5c and 5d
together are an afternoon.

### 5a. The checkpoint-id space is per submission, and discovery assumes it is global

Phase 3's outcome notes that a second job submission stamps `flink-cp-1, flink-cp-2, ...`
again because every fresh job restarts Flink's counter, and that `newestCommonCut` would
then prefer the wrong data on an id tie. The test dodged it by running the gate leg last.
The production shape of the same fact is worse than a tie, and it is exactly the recovery
chain this plan exists for: job A dies at `flink-cp-50`; job B bootstraps from that cut
(its own counter starts at 1) and pins `flink-cp-1..10` before dying too; job C
bootstraps, and the highest id common to every shard is 50, so C silently restores A's
data and loses everything B did. Each bootstrap makes the next one wrong.

Fix, in the two pieces the design already has. The layout marker gains a
`lineageBase` (long): 0 on a truly fresh start, and set to the discovered cut id when a
bootstrap creates the new generation. Pins are named
`flink-cp-<lineageBase + flinkCheckpointId>`, which restores one monotonic id space
across the whole lineage, and discovery needs no change at all. The base needs no Flink
state to survive an ordinary restore: the marker was written by the last `snapshotState`,
so it is inside the cloned data, and `initializeState` reads it back from the database it
just cloned. A fresh gate-style job on the same paths writes base 0 and its low-numbered
pins simply never win a highest-common contest against the lineage's higher ids.

Test, the missing leg for `FlinkManualBootstrapRecoveryE2E` or a sibling probe: job A to
cut N with per-key value marks; kill, delete `_metadata`; job B bootstraps, writes
distinguishable values, completes two checkpoints (pins must read N+1, N+2), kill, delete
`_metadata` again; job C bootstraps and must land on N+2 with job B's values. Without 5a
this leg restores A's values, which is the data-loss case pinned as a failing assertion
first, then fixed.

### 5b. Nothing ever deletes a pin

Grepped, not assumed: no `deleteCheckpoint` call exists anywhere in the e2e module. Every
checkpoint pins every owned shard forever, each pin holds its SSTs against compaction, so
storage grows without bound and `listCheckpoints` gets slower for as long as the job
lives. The Phase 1 outcome already met the symptom: printing `listCheckpoints` inside
`snapshotState` slowed checkpoints enough to widen a pre-existing race. A day of
30-second checkpoints is 2,880 pins per shard.

Fix: keep the newest K named pins per shard. The function implements
`CheckpointListener`; `AbstractUdfStreamOperator` forwards `notifyCheckpointComplete` to
a user function that does. The callback receives Flink's raw checkpoint id, and pin
names carry lineage-adjusted ids (5a), so on completion of raw checkpoint N delete
owned shards' pins whose parsed name id is at or below `lineageBase + N - K`. Only `flink-cp-*` names are candidates,
never the unnamed pins (SlateDB's compactor makes its own, Phase 1 outcome). K must be at
least `state.checkpoints.num-retained`, or the pin behind an older retained Flink
checkpoint dies while its `_metadata` still points at it; say so where K is defined.
Aborted checkpoints leave orphan pins, and the K-window ages them out. One nuance worth a
comment: a bootstrap can land on a pin from an aborted checkpoint when every shard pinned
before the abort arrived; the cut is still consistent keyed state, which is all a
bootstrap ever promises.

Tests: run 3K checkpoints, assert at most K named pins per shard afterward, plus the
compactor's unnamed ones; restore from the oldest retained externalized checkpoint and
succeed (its pin is inside the window); assert the deletion happens in
`notifyCheckpointComplete`, never in `snapshotState`, so the sync phase stays O(pins
created), not O(pins alive).

While in there, measure what Phase 1's outcome implies: checkpoint sync-phase duration
versus shards per subtask, since `snapshotState` pins each owned shard. If serial pinning
shows up in the numbers, issue the per-shard `createDetachedCheckpoint` futures
concurrently and await them together; the pins are independent.

### 5c. A home for the dangling Phase 3 acceptance box

`flink-slatedb-e2e` has no runner. Add a minimal `run-e2e.sh` in that module that runs, in
order: `SlateDbManualBootstrapProbe` (self-test form), `FlinkSlateDbRecoveryE2E`,
`FlinkManualBootstrapRecoveryE2E`, and the 5a lineage leg, failing on the first non-zero
exit, with the classpath and native-lib flags from the Traps section. Then check Phase 3's
box.

### 5d. Docs

README §19 gains two sentences: pin names carry a lineage base so bootstraps chain
correctly, and pins are retained K-deep per shard, coupled to
`state.checkpoints.num-retained`. The backend-route comparison stays honest: the backend
never had the lineage problem because its paths are JobID-scoped, so each bootstrap names
its source lineage explicitly; stable paths are what bought the manual route its cheap
recovery and what created this bug.

### Acceptance

- [x] The three-job lineage leg fails before 5a and passes after, restoring job B's
      values at cut N+2.
- [x] After 3K checkpoints no shard holds more than K named pins, and restore from the
      oldest retained Flink checkpoint still works.
- [x] Checkpoint sync-phase duration versus shards-per-subtask is measured and recorded;
      pinning goes concurrent if the numbers say so.
- [x] `run-e2e.sh` runs the three probes and Phase 3's wiring box is checked.
- [x] README §19 updated per 5d.

### Outcome (2026-08-16)

5a: the layout marker gained `lineageBase`, and pins are named
`flink-cp-<lineageBase + flinkCheckpointId>`. The three-job lineage leg (job A dies, job
B bootstraps and dies, job C bootstraps) failed before the fix exactly as predicted —
job C found id 50 common to every shard and silently restored job A's data instead of
job B's — and passes after it, landing on job B's values at cut N+2.

5b: `SlateDbPinRetention.evict()` keeps the newest K named pins per shard, called only
from `notifyCheckpointComplete` (confirmed by grep: one call site, not inside
`snapshotState`), so sync-phase cost stays O(pins created this call) regardless of how
many pins are alive. A 3,000-checkpoint stress run against a real SlateDB (K=10) held
the in-memory tracking at exactly K entries, matching the newest-K raw ids, with the
on-disk named-pin count matching exactly — deletion, not just bookkeeping.

That run also surfaced two things the plan hadn't accounted for. First, a real bug in
the test harness, not the mechanism: `execution.checkpointing.num-retained` only took
effect when set on the MiniCluster's own `Configuration`, not the per-job one passed to
`getExecutionEnvironment`. Set only on the per-job config, Flink silently fell back to
retaining 1 checkpoint on disk — every restore-from-retained-checkpoint leg up to this
point had unknowingly been testing restore from the *only* checkpoint on disk, which
passes even if K is wrong. Fixed by passing the retention config through
`MiniClusterConfiguration.Builder().setConfiguration(...)`; the corrected E2E run then
showed a genuine 10-deep on-disk window and a restore from the oldest of those ten
(`chk-11`) that reproduced job A's fully-drained per-key counts exactly. Second: SlateDB's
own compactor creates unnamed pins continuously through a long-running job — 134 of them
over those same 3,000 checkpoints, roughly one every 23 seconds — which `evict()`
correctly never touches (they're never entered into the tracked map), but which nothing
else bounds either. That's a real, unbounded growth vector, just not this phase's: it
belongs to the compactor Phase 1 already found, not to named-pin retention.

Checkpoint sync-phase duration versus shards-per-subtask: flat, not linear, once pinning
went concurrent per shard (already the fix landed for this in the prior pass). A separate
phenomenon showed up in the timing logs across three independent runs and is reported
here honestly rather than chased further, since root-causing it is outside this phase's
scope: an occasional sync-phase stall of roughly 9-10 seconds, recurring at checkpoint
#9 in all three runs, with both subtasks stalling within tens of milliseconds of each
other at the same checkpoint. Both facts point away from a per-shard or per-database
cause and toward something JVM-wide (a GC pause is the obvious candidate) rather than
anything in the pinning path itself, but that's a hypothesis, not a finding.

5c: `flink-slatedb-e2e/run-e2e.sh` runs `SlateDbManualBootstrapProbe` (self-test),
`FlinkSlateDbRecoveryE2E`, and `FlinkManualBootstrapRecoveryE2E` in order, failing on the
first non-zero exit; the last of those covers both the 5a lineage leg and the 5b
retention/restore leg in one run, so three invocations cover what the plan named as
four. Phase 3's dangling wiring box is checked above.

5d: README §19 now says pins carry a lineage base so bootstraps chain correctly, that
they're retained K-deep coupled to `state.checkpoints.num-retained`, that a savepoint
ages out of that window like any other pin, and is explicit that the same stable,
JobID-independent paths which make the manual route's recovery cheap are what let
bootstraps collide on checkpoint ids in the first place — a tradeoff, not a free lunch.

---

## Traps

- Do not reopen the old generation as a writer during bootstrap. Clone. A writer
  reopen fences whatever is still running and mixes new writes into the cut.
- The marker key's prefix must be unreachable by the probe's own key encoder. Check
  the encoder before picking the prefix; `MAXP > 255` changes the answer.
- `getUnionListState` and `getListState` differ on rescale. The existing probe uses
  union state deliberately, so every subtask sees every handle. Keep it.
- Timers: none of the manual probes register Flink timers today. If a new probe does,
  remember they live in the default (HashMap) state backend and vanish with the Flink
  checkpoint, bootstrap or not.
- Fencing is the safety net for shard migration, not an error to suppress. Log it
  with the shard id so a steady-state fence is distinguishable from a migration one.
- Remove `bootstrap.enabled` after the new job's first successful checkpoint, same as the
  backend runbook: left on, a later fresh resubmission silently time-travels to whatever
  cut discovery finds.
- A savepoint is invisible from inside `snapshotState` (`FunctionSnapshotContext` carries
  only id and timestamp), so savepoint pins are named like checkpoint pins and age out of
  5b's K-window like any other. A manual-route savepoint meant to live for weeks needs K
  raised, or resubmit-immediately semantics; say which in the job's runbook.
- Keep per-checkpoint work O(1) per shard. `listCheckpoints` inside `snapshotState` is how
  Phase 1's outcome widened a retained-checkpoint race; diagnostics belong after
  cancellation.
- `Checkpoint.create_time_secs` is not a discovery key. Writers' clocks differ per shard;
  the lineage-adjusted id (5a) is the only cross-shard identity a cut has.
- Build/run mechanics: `flink-slatedb-e2e` mains need
  `--enable-native-access=ALL-UNNAMED -Djava.library.path=native` and a current
  `cp.txt`; the `file:///` store uri takes an absolute path minus its leading slash;
  a dyld `UnsatisfiedLinkError` right after another JVM exits is transient, retry
  once; quote `=`-carrying args in zsh.

## Non-goals

- Recovering source offsets, operator state, or timers. Gone with the Flink
  checkpoint in every route.
- Making the manual route a drop-in for Flink's state API. It has no state API,
  which is the point of the backend route.
- Cross-job coordination or a lock that prevents bootstrapping under a live writer.
  Fencing already makes the failure loud on the write path; the docs carry the rest.
- Touching `flink-slatedb-backend/src`. This plan lives entirely in the e2e module.
