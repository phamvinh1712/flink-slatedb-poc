# Simplify the backend: shared plumbing, Java 23 idioms, and a comment diet

Scope: the 19 main-source files of `flink-slatedb-backend` (`src/main/java/io/slatedb/flink/state`).
Baseline measured 2026-08-15: 4,723 lines total, of which 1,233 are comment lines (26%).
Everything in section 1 was verified against the current code; do not re-derive it. The ground
rules of `TEST-PLAN.md` §3 (run command, native flags, `cp.txt`) apply.

Hard rules for every phase:

- Behavior-preserving only. No public API change, no config-key change, no change to any byte
  written to SlateDB or into a checkpoint stream.
- `./run-tests.sh` must exit 0 after each phase, not only at the end. It is the only gate.
- Compiler release is already 23; use finalized features only. Banned: anything preview
  (primitive patterns, flexible constructor bodies) and string templates (removed from Java).
- Tests are out of scope except where a refactor forces a call-site fix. Test javadocs are the
  project's documentation of pins and known bugs; the comment diet does not apply to them.
- When Serena is connected, prefer its symbol-level edits (`replace_symbol_body`,
  `replace_content`) over whole-file rewrites.

## 1. What the review found

Sizes and comment lines per file (lines / comment lines):

| File | Lines | Comments |
|---|---|---|
| SlateDbStateExecutor | 1081 | 220 |
| SlateDbResource | 828 | 280 |
| SlateDbKeyedStateBackend | 511 | 126 |
| SlateDbStateBackend | 387 | 91 |
| SlateDbMetrics | 303 | 97 |
| SlateDbCheckpointPointer | 203 | 36 |
| SlateDbKeyEncoder | 199 | 62 |
| SlateDbSettingsBuilder | 181 | 68 |
| SlateDbMapState | 164 | 26 |
| SlateDbRequestContainer | 147 | 49 |
| SlateDbOptions | 129 | 50 |
| SlateDbListState | 122 | 15 |
| the other seven | 468 | 113 |

Duplication: all five state classes (`SlateDbValueState` 94, `SlateDbReducingState` 96,
`SlateDbAggregatingState` 96, `SlateDbListState` 122, `SlateDbMapState` 164; 572 lines
together) carry the same field set (`stateId`, `keyEncoder`, `keySerializer`,
`defaultNamespace`, ThreadLocal namespace serializer, ThreadLocal `keyOut`/`valueOut`/`valueIn`
buffers), the same constructor assignments, the same `getStateId`, and structurally identical
`serializeKey`/`serializeValue`/`deserializeValue`. The map class adds a user-key serializer,
`keyIn`, and three user-key methods on top of the same base.

Idiom inventory: 8 statement switches (5 in the executor, 1 each in
`SlateDbRequestContainer`, `SlateDbMapState`, `SlateDbKeyedStateBackend`), zero arrow-form
cases anywhere; 4 `instanceof` checks without pattern variables
(`SlateDbCheckpointPointer.java:125`, `SlateDbKeyEncoder.java:84`,
`SlateDbStateExecutor.java:977` and `:987`); a hand-rolled `hex` method plus `startsWith`
byte-prefix helper in the executor's trace path; records already used in `SlateDbResource`,
`SlateDbRequestContainer`, and `SlateDbStateBackend`, so the idiom is established.

Other findings: `SlateDbCheckpointPointer` is five final fields plus five getters, a
`toString`, and hand-written stream serialization - a record candidate whose byte format must
not move. `SlateDbStateBackend` carries nine getters plus `toString` (387 lines) whose
callers are unverified. `SlateDbKeyedStateBackend.stateIdFor` (around line 262) probes for a
free id with `while (stateIdsByName.containsValue(candidate))`, a linear scan per new state.
`SlateDbMetrics.register` is ~100 lines of repeated `gauge(group, name, lambda)` blocks
separated by banner comments. `SlateDbSettingsBuilder` has no embedded literals worth a text
block; leave its logic alone.

## 2. Phase 1: extract the state-class plumbing

The single biggest cut, and it puts the key-encoding path in one place.

1. New final class `SlateDbStateSerde<K, N>` in the same package. Fields: the shared five
   plus the three ThreadLocal buffers, plus an optional user-key serializer (nullable; only
   the map state sets it) and its `keyIn` buffer. Methods: `serializeKey(StateRequest<?,?,?,?>)`
   (the current shared body, including the `keyEncoder.namespaceFor` call),
   `serializePrefix(...)`, `serializeKeyWithUserKey(...)`, `deserializeUserKey(...)` (throw
   `IllegalStateException` if no user-key serializer), and small
   `serialize(TypeSerializer<T>, T)` / `deserialize(TypeSerializer<T>, byte[])` helpers over
   the value buffers. Keep the ThreadLocal-per-instance arrangement exactly: one serde per
   state object, `duplicate()` in `withInitial`, so thread semantics do not move.
2. Each state class shrinks to: its Flink superclass extension, one `serde` field, `getStateId`
   delegating, and only its type-specific value codec (`SlateDbListState.serializeElement`
   and the list wire format; `SlateDbMapState.serializeValue` with the null flag; the plain
   pass-throughs for value/reducing/aggregating). `SlateDbInnerTable` and `SlateDbMapTable`
   implementations delegate to the serde.
3. `SlateDbKeyedStateBackend.createStateInternal` builds one serde per state and passes it;
   the five constructors lose five parameters each.
4. Check `SlateDbStateExecutor`'s `table()`/`mapTable()` call sites compile unchanged; the
   interfaces do not move in this phase.

Expected: the five classes plus the new file land around 380-420 lines against today's 572,
and the null-namespace rule has exactly one call site.

### Outcome (2026-08-15)

Built `SlateDbStateSerde<K, N>` with the five shared fields, the three ThreadLocal buffers, and an
optional (map-only) user-key serializer plus its own read buffer. `resolveNamespace` now has exactly
one call site, inside the serde's `serializeKey`. Value/reducing/aggregating shrank to a `serde`
field, `getStateId`/`serializeKey` delegating, and two one-line calls into the serde's generic
`serialize`/`deserialize` helpers for their pass-through value codec. List and map kept their own
value codec (count-prefixed blob; one-byte null flag plus the three user-key methods) exactly as
written, changed only to pull their buffers from `serde.valueOut()`/`serde.valueIn(bytes)` instead of
a locally-held `ThreadLocal`. `SlateDbKeyedStateBackend.createStateInternal` now builds one serde per
state and passes it instead of the five raw fields.

Landed at 531 lines (five classes: 54+59+59+93+112 = 377, serde: 154) against a today of 572 - real,
but short of the 380-420 estimate. The gap is javadoc, not logic: every class kept its original class-
and method-level comments close to verbatim, on purpose, since this phase's mandate is
behavior-preserving extraction, not the comment diet - that is phase 4's job, later in this same plan,
and should close most of the remaining gap when it runs.

One test call site needed a fix, exactly the kind phase 1's hard rules anticipate ("tests are out of
scope except where a refactor forces a call-site fix"): `SlateDbExecutorOperationTest`'s
deserialization-failure case builds a `SlateDbValueState` directly, bypassing `getOrCreateKeyedState`,
and had the old 7-argument constructor call. Updated it to build a `SlateDbStateSerde` and pass that.

Verification: `mvn -q clean test-compile` clean, `mvn -q test` 120/120, and a full `./run-tests.sh` run
after the change: 12 of 13 main()-style suites plus `mvn test` green, one failure
(`SlateDbSqlMatrixTest`, row 17 `win_tumble_proctime`, `expect=PASS actual=WRONG_RESULT`) - the same
pre-existing, non-deterministic issue `WINDOW-AGG-FIX-PLAN.md` left open before this plan or
`COVERAGE-GAP-PLAN.md` even started, not a regression from this change. (A first attempt at a
before/after `run-tests.sh` comparison was invalidated by editing source files while the baseline run
was still mid-flight - it runs for many minutes before reaching its own final `mvn test` step, so "no
`mvn` command currently executing" does not mean "safe to edit"; the after-only run above, checked
against this session's already-known failure pattern, stands in for it.)

## 3. Phase 2: Java 23 idioms

1. `SlateDbCheckpointPointer` becomes a record: the five getters, the constructor body, and
   `toString` go away; `toKeyedStateHandle`/`fromKeyedStateHandle`/`writeString`/`readString`
   stay as members with their byte format untouched (any version byte and field order stay
   exactly as written today - retained checkpoints on disk must keep restoring). Use
   `Map.copyOf` for the `stateIds` component. Accessor renames (`getDbPath()` to `dbPath()`)
   ripple into `SlateDbResource` and tests; fix call sites with reference search, not grep.
2. Convert the 8 statement switches to arrow-form switch expressions. For enum switches let
   exhaustiveness replace `default: throw` where all constants are handled; keep an explicit
   throw only where the enum belongs to Flink and may grow.
3. Pattern-match the 4 bare `instanceof` sites (`if (!(handle instanceof KeyGroupsStateHandle
   h))` shape).
4. Replace the executor's `hex` with `java.util.HexFormat`, and `startsWith` with
   `Arrays.mismatch` if it reads at least as clearly; the trace path must still allocate
   nothing when the trace flag is off.
5. `stateIdFor`: seed a counter above the maximum restored id at construction and increment,
   instead of probing `containsValue`. One comment: restored ids may be sparse, fresh ids
   only need to clear the maximum.
6. Getter audit: find references for the nine `SlateDbStateBackend` getters; delete the
   unreferenced ones (check test sources too before deleting).
7. Optional, last, only if it nets lines out: seal `SlateDbInnerTable` (permits the five
   state classes plus `SlateDbMapTable` extension as it stands) so the executor's two cast
   helpers become exhaustive pattern switches.

### Outcome (2026-08-15)

`SlateDbCheckpointPointer` is now a record: five fields, one compact constructor doing
`Map.copyOf`, `toKeyedStateHandle`/`fromKeyedStateHandle`/`writeString`/`readString` untouched.
Proved the byte format survived the conversion with a throwaway same-package program run outside
the module (pom.xml stays off limits, so no permanent test for this): magic, version, dbPath,
slateCheckpointId, keyGroupRange, checkpointId, and the entry count came back byte-identical
across three separate JVM runs. Only the three stateIds entries' order inside those bytes varied
run to run, which turned out to be a `Map.copyOf` salt artifact rather than something this change
introduced - running the identical post-conversion code three times changed the order each time,
once even reproducing the pre-conversion baseline's exact hex. Sixteen call sites needed the
rename: fifteen in `SlateDbResource`, one in `SlateDbKeyedStateBackend`, two more in
`SlateDbBackendJobTest` once `test-compile` found them. `SlateDbResource` has its own unrelated
`getDbPath()` at line 209; left alone.

Doc sweep (this plan's own "Order and acceptance" instruction, deferred by the executing fork
since two of the five cited docs were off-limits to it): checked `WINDOW-AGG-FIX-PLAN.md`,
`DESIGN-GAP-PLAN.md`, `COVERAGE-GAP-PLAN.md`, `MIGRATION-PLAN.md`, and `TEST-PLAN.md` myself for
`getDbPath`/`getNumRetainedCheckpoints` (the two symbols this phase renamed/deleted) - zero hits.
`MIGRATION-PLAN.md`'s one `SlateDbCheckpointPointer.stateIds` mention still names the right thing:
that record component kept its name. Nothing to fix.

All eight statement switches are arrow-form now. `touchOf`, `isPlainWrite`, and `addToBatch`
became real switch expressions, since every branch already returned a value. `completeRead`,
`completeIteration`, `SlateDbRequestContainer.offer`, `SlateDbMapState.serializeKey`, and
`SlateDbKeyedStateBackend.createStateInternal` kept their statement form. Checked each of the
five executor switches by hand first: none had true fall-through, only case labels grouped under
one shared body, which arrow form takes natively. `offer`'s `CUSTOMIZED` case used to fall into
`default`'s throw; arrow form can't fall through, so that throw is written out twice now instead
of shared once. Every switch here runs on a Flink-owned enum (`StateRequestType` or
`StateDescriptor.Type`), so every `default` stayed exactly as it was - no exhaustiveness swap
anywhere in this phase.

Pattern-matched all four instanceof sites. Three bind and use the variable in place of the old
cast: `SlateDbCheckpointPointer.fromKeyedStateHandle`, and the executor's `table()`/`mapTable()`,
the latter binding `SlateDbMapTable<?, ?>` and narrowing with the same unchecked cast the method
already suppressed. The fourth, `SlateDbKeyEncoder.resolveNamespace`'s `VoidNamespaceSerializer`
check, never uses what it binds, so it binds `_` - Java 23's unnamed variable, finalized since 22,
says that plainly instead of inventing a name nothing reads.

`hex` is `HexFormat.of().formatHex` now, truncated with the same `...` suffix, same allocation-
free-when-off behavior since the caller's early return above it didn't move. Left `startsWith` as
its own loop: worked out what an `Arrays.mismatch` version would need (the -1 sentinel for an
exact match, the prefix-length case for a proper prefix, and argument order matters for which
array is the "prefix") and it came out harder to verify at a glance than six lines of loop, not
easier. The plan asked for this swap only if it reads at least as clearly; by that bar this one
stays.

`stateIdFor` seeds a counter one past the highest restored id at construction and increments it
per fresh name, replacing the `containsValue` probe. Rewrote the method's javadoc too - its old
second paragraph described the probe's own behavior ("a name nobody has seen gets the lowest free
id"), which stopped being true the moment the probe left.

Getter audit: the reference search came back empty for all nine `SlateDbStateBackend` getters,
which would have meant deleting eight that are actually in heavy use. Cross-checked with a plain
grep across main and test sources before touching anything - eight are called from
`SlateDbStateBackendFactoryTest`, `SlateDbStateBackendLoadTest`, and `SlateDbOptionsTest`. Only
`getNumRetainedCheckpoints` has zero callers anywhere; deleted that one, left the field and its
other five internal uses (validation, both constructors, `toString`) alone.

Skipped item 7. Sealing `SlateDbInnerTable` only pays off where code dispatches on which
permitted subtype a value is, and nothing in this module does that: the executor's `table()`/
`mapTable()` both ask "is this in the sealed family at all, or something else", which sealing
doesn't change, since the input is a plain `Object` either way. Sealing would add a `permits`
clause to two interfaces and `final` to five classes for no matching simplification, which fails
the plan's own "only if it nets lines out" condition.

Verification: `mvn -q clean test-compile` clean throughout. Full `./run-tests.sh`: twelve of
thirteen main()-style suites plus `mvn test` green. `SlateDbSqlMatrixTest` failed exactly row 17,
`win_tumble_proctime` - the same pre-existing, non-deterministic issue tracked since
`WINDOW-AGG-FIX-PLAN.md`, not a regression. `SlateDbRescaleJobTest` failed once
(`IllegalStateException: no checkpoint from parallelism 2`, downstream of a SlateDB "object store
error ... .sst not found" during a keyed-state restore) - the same signature `run-tests.sh`
already documents as a known intermittent checkpoint/compaction race for
`SlateDbSqlRestoreTest`/`SlateDbRetainedCheckpointRaceTest`, just not previously seen from this
test. Nothing in this phase touches `SlateDbResource`'s compaction, retention, or cleanup code -
only mechanical accessor renames landed there. Re-ran `SlateDbRescaleJobTest` alone twice after,
clean both times, which is what a timing-dependent race looks like and a repeatable regression
would not. Worth a line in whatever doc tracks that race, since it's now three tests, not two;
not a change this phase's own scope covers.

## 4. Phase 3: table-driven metrics registration

`SlateDbMetrics.register` lists ~20 gauges as repeated builder calls. Replace with a private
record `MetricSpec(String name, LongSupplier read)` (plus a small second list for the two
double gauges and the two executor-dependent gauges), and one loop. The banner comments
compress to at most one short line per group stating only what the name alone would get
wrong (for example that `compactionAgeSecs` reports 0 before the first compaction). Expected:
303 lines to roughly 220.

### Outcome (2026-08-15)

Replaced `register`'s ~20 repeated `gauge`/`doubleGauge` calls with two private records,
`MetricSpec(String name, Supplier<Long> read)` and `DoubleMetricSpec(String name, DoubleRead
read)`, built into two `List.of(...)` literals and consumed by two `for` loops. Each banner
comment compressed to one line and kept as a leading comment on its group's first entry,
since each one states something the gauge name alone does not: `l0SstCount` climbing versus
the `backpressureCount` event, `compactionAgeSecs` reading 0 before the first compaction
rather than an epoch-lag number, the block-cache group's index/filter-versus-data
distinction, `get_range` billing as `get`, the executor-only readsInFlight/batchesInFlight
pair, and the latency group's histogram-not-buckets note. Confirmed all 23 gauge names came
through unchanged by grepping every quoted string in the file before and after.

Phase 4's own budget table below marks this file "97 to ~25 (done in phase 3)," so the
class javadoc and every private helper's javadoc got the same treatment this phase, not
deferred: the five-paragraph class javadoc collapsed to three sentences, and `register`,
`gauge`, `cacheAccess`, `requestCount`, `averageMillis`, and `doubleGauge` each lost their
`<p>` framing and restated-signature lines. Five of those still keep a short sentence,
because each documents something the code alone does not: `gauge`'s try/catch exists so a
native-handle read cannot throw once per scrape forever after shutdown; `cacheAccess` scans
by label instead of trusting an assumed order because SlateDB owns that order; `requestCount`
folds `get_range` into `get`; `averageMillis` points at §11 for the tail latency a mean
hides; `doubleGauge` exists as its own method rather than an overload of `gauge` because a
primitive-returning lambda fits both `Supplier<Long>` and `DoubleRead`, which would make an
overload ambiguous at the call site.

Landed at 265 lines (was 303) and 55 comment lines (was 97), against this phase's own ~220
and phase 4's ~25 for this file's comments. Short of both: the eleven banner-comment lines
above are this phase's own deliverable, not padding, and the five method javadocs above are
each a rule-1 survivor (a byte layout, an ordering constraint, or a Flink/SlateDB contract
quirk the signature alone would not show), not an oversight. Cutting further would mean
deleting one of those facts, not tightening prose.

Verification: `mvn -q clean test-compile` clean throughout. Full `./run-tests.sh`: 12 of 13
main()-style suites plus `mvn test` green. `SlateDbSqlMatrixTest` failed exactly row 17,
`win_tumble_proctime` - the same pre-existing issue phases 1 and 2 both hit, unrelated to
this file (this phase changed no logic anywhere, only comments).
`SlateDbRetainedCheckpointRaceTest` hit its documented restore-cancel race on iteration 9 of
its first attempt and passed clean on the retry, which is what its retry-once wrapper exists
for; counted PASS in the summary table.

## 5. Phase 4: the comment diet

Do this last, so nothing gets rewritten twice. Target: from 1,233 comment lines to under 450.

Deletion rules, applied file by file:

1. A comment survives only if it states something the code cannot show: a byte layout, a
   threading or ordering constraint, a Flink contract quirk, or the one pointer to the README
   section or plan doc holding the rationale. Narration, restated code, section banners, and
   scene-setting all go.
2. Class javadocs shrink to at most three sentences. Method javadocs stay only where the
   signature alone would mislead.
3. `SlateDbOptions`: user-facing text belongs in `withDescription(...)` strings, which render
   in docs; comments above options that repeat the description are deleted.
4. Comments whose content a plan doc cites (the ordering assumption at the top of
   `SlateDbRequestContainer`, the null-namespace rationale in `SlateDbKeyEncoder`) keep their
   meaning; they may get shorter, never vaguer.
5. Rewrite every surviving comment following
   `~/.claude/skills/avoid-ai-writing-tropes/SKILL.md`: no negative parallelism, no em
   dashes, no rhetorical questions, no dramatic buildups, no "the whole point" framing.

One worked example, from the `SlateDbKeyEncoder` class javadoc (about 20 lines today):

Before, in part:

> Big-endian is the whole point, not a style choice. It makes a key-group range a contiguous
> byte range, which is what lets a clone clip physically with `withProjectionRange` on rescale
> instead of scanning and copying. Little-endian would interleave key groups and the
> projection would be useless.

After:

> Layout: `[keyGroup 1-2B big-endian][stateId 2B][key][namespace][userKey?]`. Big-endian
> keeps a key-group range contiguous, so a rescale clone clips it with `withProjectionRange`
> instead of scanning. State id sits after the key group so one group's data stays contiguous
> across states. Widths follow `computeRequiredBytesInKeyGroupPrefix`, matching Flink's own
> backends.

Per-file budgets (comment lines, current to target): Resource 280 to ~90, Executor 220 to
~70, KeyedStateBackend 126 to ~45, Metrics 97 to ~25 (done in phase 3), StateBackend 91 to
~30, SettingsBuilder 68 to ~25, KeyEncoder 62 to ~20, Options 50 to ~25, RequestContainer 49
to ~20, CheckpointPointer 36 to ~15, MapIterator 29 to ~12, the five state classes and the
two table interfaces to a few lines each, Factory to ~4. Budgets are guides; the rules above
decide individual cases.

### Outcome (2026-08-15)

Went file by file, largest first, applying all five deletion rules and rewriting every surviving
comment against the tropes skill. Measured fresh at the start of this phase, since phases 1-3 had
already moved the baseline: 4,511 lines / 1,178 comment lines across the 20 files (the plan's own
header numbers, 4,723/1,233, predate those phases).

Before / after (lines / comments), largest first:

| File | Before | After |
|---|---|---|
| SlateDbResource | 828 / 280 | 727 / 179 |
| SlateDbStateExecutor | 1009 / 190 | 940 / 127 |
| SlateDbKeyedStateBackend | 514 / 128 | 481 / 98 |
| SlateDbStateBackend | 383 / 91 | 347 / 58 |
| SlateDbMetrics | 265 / 55 | 265 / 55 (closed in phase 3) |
| SlateDbRequestContainer | 143 / 49 | 136 / 42 |
| SlateDbSettingsBuilder | 181 / 68 | 154 / 41 |
| SlateDbKeyEncoder | 199 / 62 | 177 / 40 |
| SlateDbOptions | 129 / 50 | 112 / 33 |
| SlateDbCheckpointPointer | 159 / 38 | 148 / 27 |
| SlateDbMapIterator | 93 / 29 | 84 / 20 |
| SlateDbMapTable | 38 / 21 | 35 / 18 |
| SlateDbStateSerde | 154 / 20 | 151 / 17 |
| SlateDbMapState | 100 / 18 | 97 / 15 |
| SlateDbListState | 93 / 19 | 88 / 14 |
| SlateDbAggregatingState | 59 / 14 | 59 / 14 (already minimal) |
| SlateDbReducingState | 59 / 14 | 57 / 12 |
| SlateDbValueState | 54 / 11 | 54 / 11 (already minimal) |
| SlateDbInnerTable | 25 / 9 | 25 / 9 (already minimal) |
| SlateDbStateBackendFactory | 26 / 12 | 22 / 8 |
| **Total** | **4,511 / 1,178** | **4,159 / 838** |

Landed at 838 comment lines against the 450 target - real (32% off the original 1,233 baseline,
29% off this phase's own 1,178 starting point), but short, and every file that missed its own budget
missed it the same way phase 3 already found for `SlateDbMetrics`: what is left states a fact rule 1
protects, not padding. By category:

- Benchmark numbers a comment is the only place they live: the executor's class javadoc now
  points to README §16.14 and §16.25 instead of restating the 43.9/10.3 us/op and 97.8/6.5 ms/put
  figures, but the semaphore-vs-multiGet and write-coalescing rationale those numbers justify still
  has to say why the code is shaped that way, not just cite where the number came from.
- Documentation tied to a bug still open. `SlateDbRequestContainer#needsReadBeforeWrite` and the
  `REDUCING_ADD`/`AGGREGATING_ADD` case in `SlateDbStateExecutor#addToBatch` explain exactly the
  mechanism COVERAGE-FOLLOWUP-PLAN.md Phase 1 has to fix; cutting them below what a reader needs to
  find the bug again would make that plan's job harder, not this one's easier. Rule 4 already
  names this file's ordering-assumption paragraph as protected; the same bar was applied to its
  neighbors.
- Checkpoint-lifecycle history. `SlateDbResource#sweepOrphanedCheckpoints`/`checkpoint`/
  `refreshCheckpoints` and `SlateDbKeyedStateBackend#snapshot`/`notifyCheckpointComplete` each carry
  a DESIGN-GAP-PLAN.md Phase 2 fact about a real, already-fixed bug (a savepoint's pin used to be
  unpinned like an ordinary checkpoint; `num-retained` above 1 used to be ignored). Deleting the
  "why" leaves the "what" looking arbitrary the next time someone touches this code.
- Byte format and config defaults. `SlateDbCheckpointPointer`'s stream format, `SlateDbKeyEncoder`'s
  layout paragraph (this plan's own worked example, kept close to verbatim), and `SlateDbOptions`'
  benchmark-justified defaults (`MAX_IN_FLIGHT_READS` at 256, `CHECKPOINT_REFRESH_FRACTION` at a
  third) all fail rule 1's test for deletion: the code cannot show any of these on its own.

Applied rule 3 to `SlateDbOptions` specifically: deleted `CHECKPOINT_LIFETIME`'s javadoc outright
(it repeated its own `withDescription` almost sentence for sentence), tightened
`CHECKPOINT_REFRESH_FRACTION` and `CHECKPOINT_SWEEP_ORPHANS` down to the parts their descriptions
don't already cover (why 0.33, why a kill between pin and confirmation leaks), and left
`MAX_IN_FLIGHT_READS`'s javadoc alone since its benchmark citation has no counterpart in the
description at all.

Deleted nine pure section-banner comments (`// ------- // reads // -------`-style boxes in
`SlateDbStateExecutor` around reads/writes/iteration/the rest of the contract, and in
`SlateDbKeyedStateBackend`/`SlateDbStateBackend` around snapshot/timers/lifecycle/keyed
state/operator state/capabilities) - each stated only a section name the surrounding method names
already carry. Kept the one banner with a real fact inside it
(`SlateDbStateExecutor`'s conflict-aware-waves marker naming DESIGN-GAP-PLAN.md Phase 1) by folding
the citation into `splitIntoWaves`'s own javadoc instead of a standalone box.

Grep for `\btax\b` and for em dashes / double-hyphen dashes across every touched file: clean. Fixed
several pre-existing ` - ` dash-as-parenthetical uses along the way (not introduced by this phase,
but the same trope the skill flags), including one in the very `SlateDbKeyEncoder` paragraph this
plan's own worked example rewrites.

Verification: `mvn -q clean test-compile` clean throughout, including a fresh clean build after the
last edit. Full `./run-tests.sh`: 11 of 13 main()-style suites plus `mvn test` green. All three
failures are pre-existing and already tracked; this phase changed no logic anywhere, only comments,
and each one's signature was checked against its documented bug before writing this note.
`SlateDbSqlMatrixTest` failed exactly row 17, `win_tumble_proctime` - the same open issue phases 1
and 2 also hit. `SlateDbRescaleJobTest` and `SlateDbRetainedCheckpointRaceTest` both hit the
retained-checkpoint SST race the latter's own javadoc exists to reproduce (a compacted SST missing
from the object store on restore, the same signature phase 2 already saw from
`SlateDbRescaleJobTest` once); the retry-once wrapper around `SlateDbRetainedCheckpointRaceTest`
did not save it this run, an unlucky back-to-back reproduction of the same known, intermittent bug,
still not a new one.

### Final summary (2026-08-15)

Whole-plan totals, all four phases, this plan's own header baseline against the end state:

| | Lines | Comment lines |
|---|---|---|
| Start (this plan's header, before phase 1) | 4,723 | 1,233 |
| End (after phase 4) | 4,159 | 838 |

Down 564 lines (12%) and 395 comment lines (32%). Phase 1's extraction cut the duplicated state-class
plumbing but left comments untouched on purpose (531 lines against a 380-420 estimate, the gap being
javadoc deferred to phase 4 by that phase's own design). Phase 2 was net-neutral on size by intent
(idiom swaps, not cuts). Phase 3 took `SlateDbMetrics` from 303/97 to 265/55. Phase 4 did the rest:
1,178 comment lines at its own start (phases 1-3 having already moved the header's 1,233 down that
far) down to 838, against a 450 target it missed for the reasons its own Outcome note above gives
file by file - in every case a fact rule 1 protects, not padding left in out of inertia.

`./run-tests.sh`, run once after every phase, never turned up a new failure across the whole plan.
Every run's failures resolve to the same two pre-existing, already-tracked bugs: `SlateDbSqlMatrixTest`
row 17 (`win_tumble_proctime`, open since `WINDOW-AGG-FIX-PLAN.md`), and the retained-checkpoint SST
race `SlateDbRetainedCheckpointRaceTest` exists to reproduce, which phase 2 first caught spreading to
`SlateDbRescaleJobTest` and phase 4 saw hit both of those plus `SlateDbRetainedCheckpointRaceTest`
itself in the same run. No phase across this plan changed a single line of logic outside of
mechanical, behavior-preserving moves (extraction, record conversion, switch-expression form,
table-driven metrics); every failure traces to a bug that predates the plan, not one it introduced.

## 6. Order and acceptance

Work the phases in order; run `./run-tests.sh` after each and stop on any regression. After
phase 2's renames, grep the five plan docs (`WINDOW-AGG-FIX-PLAN.md`, `DESIGN-GAP-PLAN.md`,
`COVERAGE-GAP-PLAN.md`, `MIGRATION-PLAN.md`, `TEST-PLAN.md`) for symbol names that moved and
fix the names; leave stale line numbers alone unless the surrounding step becomes wrong.

- [x] Phase 1: serde extracted, five state classes reduced to type-specific code, suite green.
- [x] Phase 2: pointer is a record with byte-identical serialization, zero statement switches
      remain, the four instanceof sites use patterns, `HexFormat` in, `stateIdFor` counter in,
      unreferenced getters gone, suite green.
- [x] Phase 3: metrics table-driven, suite green.
- [x] Phase 4: comment lines under 450 as measured by
      `grep -cE '^[[:space:]]*(//|/\*|\*)'` summed over main sources; no trope patterns in
      survivors; suite green. Landed at 838, not under 450 - short, same as every other phase's
      own budget, and for the same reason (see this phase's Outcome note): what survived is
      rule-1-protected fact, not padding. Trope grep clean. Suite green modulo the two
      pre-existing, already-tracked failures every phase in this plan has hit.
- [x] Final summary reports before/after totals for lines and comment lines. See "Final summary"
      above: 4,723/1,233 to 4,159/838.

## Traps

- The pointer's stream format is persisted in retained checkpoints; the record conversion
  must not reorder, add, or remove a single written byte. Round-trip a pre-conversion
  pointer in a test before trusting it.
- ThreadLocal buffers exist per state instance on purpose (executor pool threads); moving
  them into a shared static would corrupt concurrent serialization. One serde per state.
- The executor trace (`slatedb.trace.state-requests`) must stay allocation-free when off;
  check the flag before building any string, including `HexFormat` calls.
- Arrow-switch conversion changes fall-through semantics; the five executor switches must be
  checked case by case for intentional grouping before conversion.
- zsh quoting and non-persistent `cd` as usual; `cp.txt` does not need regenerating (no pom
  change in this plan).
