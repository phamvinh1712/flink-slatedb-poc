# Investigate and fix: wrong results under the async window aggregate

Target: the two WRONG_RESULT rows in `SQL-SUPPORT-MATRIX.md`, `win_tumble_onephase_diag`
(row 15, event time) and `win_tumble_proctime` (row 17). This plan expands
`DESIGN-GAP-PLAN.md` Phase 1 and replaces its steps; the ground rules in `TEST-PLAN.md` §3
(run command, native flags, `file:///` path split, `cp.txt`) apply throughout.

Everything in section 2 was verified against the Flink 2.3.0 sources on 2026-08-15. Do not
re-derive it; start at section 4.

---

## 1. The bug as recorded

- `win_tumble_onephase_diag`: event-time TUMBLE, forced through `AsyncStateWindowAggOperator`
  with `table.optimizer.agg-phase-strategy=ONE_PHASE`. Runs, wrong contents. The
  triangulation run (HashMap backend, async enabled, same operator through the sync adaptor)
  matches the sync baseline exactly.
- `win_tumble_proctime`: proctime TUMBLE. The debug dump showed 2 windows where 8 were
  expected, one window holding about 5x the per-window count, 4 window boundaries missing.
- Every operator that passes the matrix (group agg, joins, dedup keep-last, TopN) keeps its
  state under `VoidNamespace`. The window aggregate is the only operator in the matrix that
  uses real namespaces (one `Long` slice per window), and it is the only one that returns
  wrong data. That correlation points the investigation at the namespace path.

Specs live in `src/test/java/io/slatedb/flink/state/sql/SlateDbSqlMatrixTest.java`
(rows around lines 287-350); the harness is `SqlHarness.java` in the same package, and
`SQL_MATRIX_DEBUG=1` makes it dump materialized rows.

## 2. Verified facts, so you do not have to re-read Flink

How the operator talks to state (all paths end at this backend's `SlateDbStateExecutor`):

1. Elements do not touch state one by one. `AsyncStateRecordsWindowBuffer` collects rows in
   managed memory keyed by (key, sliceEnd) and flushes when the buffer fills, when a
   watermark makes a window fire, or at a checkpoint
   (`AsyncStateRecordsWindowBuffer.java:88-147`).
2. A flush walks the buffered (key, window) entries. For the current record's key it calls
   `combineFunction.asyncCombine(window, rows)` directly. For every other key it wraps the
   same call in `keyContext.asyncProcessWithKey(key, ...)`
   (`AsyncStateRecordsWindowBuffer.java:129-141`). On the watermark path the operator calls
   `advanceProgress(null, ts)`, so every entry takes the `asyncProcessWithKey` route
   (`AsyncStateWindowAggOperator.java:216`).
3. `asyncCombine` is a chained read-modify-write:
   `accState.asyncValue(window).thenCompose(acc -> ... accState.asyncUpdate(window, acc))`
   (`AsyncStateAggCombiner.java:69-96`). The update request is created only inside the get's
   callback, so a get and its update can never sit in one executor container.
4. `WindowAsyncValueState` passes the window by mutating shared state immediately before
   each request: `windowState.setCurrentNamespace(window); windowState.asyncValue()` and the
   same for update and clear (`WindowAsyncValueState.java:38-58`).
5. The namespace is captured at request creation, from the record context:
   `StateRequest` stores `this.namespace = context.getNamespace(state)` in its constructor
   (`StateRequest.java:62`), and `RecordContext.getNamespace` returns null when that
   context's map has no entry for the state (`RecordContext.java:172-180`).
   `setCurrentNamespace` writes into the current context
   (`AbstractKeyedState.java:72-73`). The field is annotated `@Nonnull`; nothing enforces it.
6. `asyncProcessWithKey` builds a fresh record context for the target key, issues a
   SYNC_POINT under it, and runs the processing as that sync point's callback
   (`AbstractAsyncKeyOrderedStreamOperator.java:179-191`). Key accounting serializes two
   contexts on the same key, so two read-modify-writes for one (key, window) should not
   overlap. The AEC comment at `AsyncExecutionController.java:394-402` documents the derived-
   request overdraft that makes this path legal.
7. Window firing: on timer, the processor reads `windowState.asyncValue(windowEnd)`
   (`AsyncStateSliceUnsharedWindowAggProcessor.java:57-59`), emits, and expired slices are
   cleared with `windowState.asyncClear(slice)` in a loop
   (`AbstractAsyncStateSliceWindowAggProcessor.java:192`).
8. The state is created with default namespace `Long.MIN_VALUE`
   (`AbstractAsyncStateSliceWindowAggProcessor.java:79`, passing `defaultWindow` into
   `getOrCreateKeyedState` at `AbstractAsyncStateWindowAggProcessor.java:75-83`).

How this backend handles the namespace:

9. All five state classes serialize the key as
   `request.getNamespace() == null ? defaultNamespace : request.getNamespace()`
   (for example `SlateDbValueState.java:66-68`; same pattern in list, map, reducing,
   aggregating). This substitution is the designed path for `VoidNamespace` states, where no
   code ever calls `setCurrentNamespace` and every request legitimately carries null.
10. For the window state that same substitution is a silent trap: any request that arrives
    with a null namespace lands on `Long.MIN_VALUE`. Many windows collapsing into one bucket
    while real window boundaries go missing is exactly what that produces, and
    `Long.MIN_VALUE` encodes as `0x80 00 00 00 00 00 00 00`, which makes it a recognizable
    fingerprint in the database.
11. The executor phases each container: all gets, then one `WriteBatch`, then iterations
    (`SlateDbStateExecutor.java:130-132`). `SlateDbRequestContainer.java:16-19` assumes two
    requests for one key never share a container. Fact 3 plus key accounting (fact 6) means
    the window operator should not violate that, but the assumption has never been checked
    at runtime.

## 3. Ranked hypotheses

- H1, null-namespace collapse (ours to surface, maybe Flink's to cause). Somewhere on the
  flush, fire, or clear path a request is created under a record context whose namespace map
  lacks the entry, `getNamespace()` returns null despite the `@Nonnull` annotation, and this
  backend silently rewrites it to `Long.MIN_VALUE` (facts 5, 9, 10). The adaptor never shows
  this because it executes each request at creation, before any context switch. Fingerprint:
  a fat value under namespace `Long.MIN_VALUE`.
- H2, executor batch conflict (ours). Two requests for one (key, namespace) share a
  container and the read-before-write phasing inverts program order or loses one of two
  read-modify-writes (fact 11). Static analysis says facts 3 and 6 should prevent it;
  runtime proof is missing.
- H3, wrong-but-non-null namespaces (Flink's). The request arrives carrying a different
  window than the operator intended (a context-switch race around fact 4). Ours to prove,
  upstream's to fix.
- H4, row 17 only: proctime bunching is not corruption. Proctime windows are stamped when
  the mailbox processes the element; a slow backend processes in bursts, so few fat windows
  can be legal. If totals are right and every row sits in a real window, the invariant is
  wrong, not the backend.

## 4. Steps

### Step 1: make the repro single-shot

Give `SlateDbSqlMatrixTest` an optional argument: a comma-separated spec-name filter that
runs only the named specs (check first whether `main` already parses args; if not, add it).
Confirm both failures still reproduce:

```bash
cd flink-slatedb-backend
mvn -q test-compile
SQL_MATRIX_DEBUG=1 java --enable-native-access=ALL-UNNAMED \
    -Djava.library.path=../flink-slatedb-e2e/native \
    -cp "target/classes:target/test-classes:$(cat cp.txt)" \
    io.slatedb.flink.state.sql.SlateDbSqlMatrixTest win_tumble_onephase_diag,win_tumble_proctime
```

Save both debug dumps; they are the before picture.

### Step 2: trace every state request at the backend boundary

Add a request trace to `SlateDbStateExecutor`, on when the system property
`slatedb.trace.state-requests` is set. At the three points that serialize keys (`issueGet`,
`issueReadForWrite`, `addToBatch`) log one line per request:

```
seq=<arrival#> container=<id> type=VALUE_GET state=<id> kg=<keyGroup> key=<hex, first 16 bytes>
ns=<decoded long if the namespace section is 8 bytes, else hex> nsWasNull=<true|false> valueBytes=<n>
```

`nsWasNull` is the important column: thread a flag out of the state's `serializeKey` (or log
from the state classes instead; either is fine, pick the smaller diff). Give the container an
id from a static counter and stamp arrival order in `SlateDbRequestContainer.offer`.

Run the event-time diag spec at parallelism 1 with the trace on. Keep the log.

### Step 3: dump what actually landed in the database

Write a small main `SlateDbWindowStateDump` (test scope) that opens the job's SlateDB path
after the run (the harness knows the temp root; print it in debug mode) with a `DbReader`,
scans everything, and decodes each key with the `SlateDbKeyEncoder` layout: key group, state
id, key bytes, last 8 bytes as a big-endian long namespace. Print a histogram: per state id,
namespace value, entry count, total value bytes.

Expected if healthy: for the acc state, one entry per (key, window), 8 distinct window longs
per key, none of them `Long.MIN_VALUE` (-9223372036854775808).

### Step 4: read the two artifacts and branch

| Observation | Verdict | Go to |
|---|---|---|
| Trace has `nsWasNull=true` rows for the window state; dump shows the fat entry at `Long.MIN_VALUE` | H1 confirmed | Step 5 |
| Trace namespaces all non-null and correct, but the same (key, ns) appears twice in one container with a write involved | H2 confirmed | Step 6 |
| Trace namespaces non-null but wrong (updates carry a different window than the matching get), dump consistent with the wrong namespaces | H3 confirmed | Step 7 |
| Trace and dump both correct, emitted rows still wrong | The read/emit side: instrument `completeRead` values for the fire-path gets and diff against the dump; suspect deserialization or the emit ordering, and escalate with the same trace discipline | - |

### Step 5: H1, the null-namespace collapse

1. Stop masking, unconditionally. In each state class, when the state was created with a
   namespace serializer other than `VoidNamespaceSerializer` and `request.getNamespace()`
   returns null, throw `IllegalStateException` naming the state, the request type, and the
   fact that a namespaced request arrived without a namespace. The silent substitution stays
   only for void-namespace states, which is what it was for. This turns any recurrence of
   the corruption into a loud failure. Keep this change regardless of everything else.
2. Find where the null comes from. Extend the trace: when the null is detected, also log
   `System.identityHashCode(request.getRecordContext())` plus the request type, and add a
   matching log in a temporary patched copy of the flush/fire path if needed. The suspects,
   in order: the sync-point callback of `asyncProcessWithKey` running under a context other
   than the one `setCurrentNamespace` wrote to (facts 4-6), and the timer-fire path.
3. Attribute upstream. Search the Flink JIRA for existing reports
   (`AsyncStateWindowAggOperator wrong result`, `asyncProcessWithKey namespace`,
   `RecordContext namespace null`) and check whether `master` changed
   `WindowAsyncValueState`, `RecordContext`, or the sync-point callback context handling
   since 2.3.0 (`git log --oneline -- <paths>` on a Flink checkout, or the GitHub UI). If the
   defect is in Flink, file it with the trace excerpt and the minimal SQL repro, and record
   the issue link in the matrix notes.
4. Whether or not an upstream fix exists, decide the local outcome: with the throw from
   item 1 in place, the diag spec either passes (if the null never actually happens outside
   the race you found and fixed) or fails loudly with the new message. A loud failure with
   an upstream attribution is an acceptable end state for the matrix (classification stays
   informative); silent corruption is not.

### Step 6: H2, the executor conflict

Only if step 4 pointed here.

1. Keep a permanent conflict detector: behind `slatedb.batch.conflict.check`, group each
   container's requests by full serialized key bytes and log any key touched twice where at
   least one touch is a write or read-modify-write (map prefix operations count as touching
   their whole prefix).
2. Fix by waves: using the arrival order from step 2's stamps, cut the container into
   consecutive waves, starting a new wave whenever the next request conflicts with the
   current wave (same key with a write involved; two plain puts do not conflict, they apply
   in order inside one `WriteBatch`). Run the waves strictly one after another, each with the
   existing read, write, iterate phasing. A conflict-free container is one wave and keeps
   today's shape and cost.
3. Re-run the DataStream mains and the full matrix; the group-agg and join rows must not
   slow down or change classification.

### Step 7: H3, wrong namespaces from above

Ours to document, upstream's to fix. File the Flink issue with the trace showing
set-vs-captured divergence, link it from the matrix notes, and leave the diag spec marked
WRONG_RESULT with the attribution. Add the step 5 item 1 throw anyway if any nulls appeared.
Check whether ForSt reproduces it for the report's sake:
`org.apache.flink:flink-statebackend-forst:2.3.0` test-scope, `state.backend.type: forst`,
async on; note in the report if its native library refuses to load on this machine.

### Step 8: settle row 17, the proctime spec

After the event-time row is resolved, re-run `win_tumble_proctime` with the debug dump and
the trace:

- If the corruption is gone and what remains is few-but-legal windows (total row count
  correct, every window a real proctime window), reclassify: this is proctime assignment
  under a slow backend, which bunches elements into the windows that are current when the
  mailbox gets to them. Weaken the spec's invariant to totals only, set the expectation to
  PASS, and write one matrix note sentence saying proctime window spread is
  latency-dependent by design.
- If per-window corruption persists with correct namespaces, it is the same bug family;
  return to step 4 with this spec as the repro.

### Step 9: lock it in

1. Promote `win_tumble_onephase_diag` from diagnostic to a permanent matrix row with its
   final expectation (PASS if fixed here; WRONG_RESULT plus the upstream link if attributed
   away). Update rows 15 and 17 and rewrite the two notes at the bottom of
   `SQL-SUPPORT-MATRIX.md`: the "likely I/O-latency-induced timer backlog" guess must be
   replaced by what was actually found.
2. Re-run the full matrix and all five DataStream mains; classifications other than 15/17
   must not move.
3. Update `DESIGN-GAP-PLAN.md` Phase 1 status (point it at this file), and the README
   §15.5/§15.7 sentence on SQL window aggregation if the outcome changed what works.
4. Keep in the codebase: the null-namespace throw, the request trace flag, the conflict
   detector flag, and the `SlateDbWindowStateDump` tool. Delete nothing that made the bug
   visible.

## 5. Acceptance

- [x] Both rows explained by evidence (trace plus dump), not by hypothesis - row 15 fully; row 17
      only as far as ruling out H1/H2 and the same mechanism as row 15, not to a full root cause.
- [x] No silent namespace substitution remains for namespaced states.
- [x] Row 15 is WRONG_RESULT with the mechanism identified and written up (`SlateDbKeyEncoder`
      area, `AsyncStateAggCombiner#asyncCombine`) - **not yet filed upstream**, since that is an
      external, public action this pass did not have standing to take on its own.
- [ ] Row 17: none of the three offered outcomes fit. Not PASS (500 of 2000 rows go missing, not
      merely a tolerable last-window gap). Not fixed. Not the same mechanism as row 15 (evidenced,
      not guessed: proctime timers register synchronously per record rather than inside the
      buffer flush, and `onProcessingTime` chains the fire onto its own flush rather than firing
      and forgetting it - the exact asymmetry that makes row 15's race possible does not exist on
      this path). Left open with a materially better description than it had before, rather than
      forced into one of the three.
- [x] Full matrix and the five mains green apart from documented changes (`run-tests.sh` full
      pass, plus a standalone unfiltered matrix run: 2 WRONG_RESULT rows, 0 verify rows, no other
      spec's classification moved).
- [x] Matrix notes, DESIGN-GAP-PLAN Phase 1, and README scope text agree with the outcome.

### Outcome (2026-08-15)

Steps 1-4 ran as written: the repro was made single-shot (`SlateDbSqlMatrixTest` now accepts a
comma-separated filter and an `SQL_MATRIX_PARALLELISM` override for diagnostic runs), the request
trace and `SlateDbWindowStateDump` both landed and stay in the codebase, and both artifacts came
back clean for row 15 - no null namespace, no same-container conflict, no context that ever
touches more than one (key, namespace) pair across its own get/update/clear chain. That ruled out
H1, H2, and H3 as originally framed and forced a fourth line the plan's own decision table
anticipated: escalate with the same trace discipline. It paid off. The dump showed one
leftover accumulator entry, deterministically, across four separate runs - always the same key
group, always the chronologically last window in the run, always a window only that one key's
data ever reaches. Reading `AsyncStateRecordsWindowBuffer`, `AsyncStateAggCombiner`, and
`AsyncStateWindowAggOperator` from the actual Flink 2.3.0 source (`gh api` against
`apache/flink@release-2.3.0`, not decompiled guesswork) pinned the mechanism down to
`asyncCombine`'s own comment: it skips registering an event-time timer for a window whenever
`isWindowFired(window, currentWatermark, ...)` is already true, and `preProcessWatermark` fires
the buffer flush that would create that window without ever awaiting it before letting Flink's
own timer sweep run. A window whose only data arrives in the same flush the terminal watermark
triggers loses the race every time. Step 5 item 1 (the defensive throw) landed regardless, across
all five state classes via one shared `SlateDbKeyEncoder.resolveNamespace` helper, and stays dead
code for every case this pass exercised - which is the point: it turns a silent recurrence into a
loud one. Steps 5 items 2-4 (attribute upstream, decide the local outcome) are done in substance,
not in the form of a filed issue - see the acceptance line above.

Step 8 did not resolve as its own decision table expected. `win_tumble_proctime`'s corruption is
real, not a legal-bursty-window artifact (H4): 500 of 2000 rows are missing outright, not just
redistributed into fewer windows, across every run tried. The request trace over that same run is
just as clean as row 15's - no null or conflicting namespace - which means whatever collapses 8
windows into 2 happens above this backend, same as row 15. But the mechanism cannot be the same
one: proctime timer registration is synchronous and per-record, not deferred into a buffer flush,
and `onProcessingTime` explicitly chains the fire onto its own flush's completion rather than
firing it and moving on. Attribution across otherwise-identical runs was not even stable - the
same query's triangulation run sometimes reproduced the same invariant violation on HashMap+async
and sometimes did not - which is a genuine race, not the rock-solid determinism row 15 has. This
pass characterized row 17 far more precisely than before (exact shape, ruled-out causes,
structural reason it cannot share row 15's mechanism) without reaching a root cause. Left for
whoever picks this up next, most likely as its own investigation into proctime timer registration
and buffer-flush timing under backpressure - the same trace-then-dump discipline this file used
should still apply.

## Traps

- zsh: quote globs, and avoid bare `===` in echo.
- Regenerate `cp.txt` after adding the ForSt dependency, or it will not be on the classpath.
- The trace must not allocate per request when its flag is off; the matrix runs 40 specs.
- `Long.MIN_VALUE` prints as `-9223372036854775808`; in key hex it is `80` followed by seven
  `00` bytes, big-endian, in the last 8 bytes of the acc-state key.
- Parallelism 1 for every diagnostic run; two subtasks interleave the trace.
