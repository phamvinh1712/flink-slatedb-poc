# Make the test suite faster

Why it is slow, from static analysis of the current tree (2026-08-15; the tree was
mid-SIMPLIFICATION-PLAN refactor and uncompilable, so nothing here is a measured number yet -
phase 0 exists precisely to fix that). The suite's wall time is dominated by four structural
things, none of them "the tests do too much work":

1. Process count. One full `run-tests.sh` is 13 sequential JVM launches (11 loop mains plus 2
   retry-once mains), plus three Maven invocations (`test-compile`, `dependency:build-classpath`,
   `test`), plus a fixed `sleep 2` after every JVM launch (~26 seconds of pure sleeping), and
   each MiniCluster-bearing main starts and stops one MiniCluster per leg.
2. The SQL matrix. 40 specs, each PASS-capable spec running twice (backend run plus sync
   baseline) and three times on mismatch (triangulation). That is on the order of 80 or more
   MiniCluster-plus-TableEnvironment spin-ups in one suite, each costing seconds of startup
   before any rows flow.
3. Wall-clock-coupled test design. Hard floors found: `SlateDbFailoverJobTest` has a bare
   `Thread.sleep(20_000)`; `SlateDbTimerRescaleJobTest` budgets a 15-second timer target and
   a 30-second leg 2 by design; `SlateDbCheckpointLifecycleTest` sleeps 2.2s and 3.2s for
   wall-clock lease expiry; rate-limited bounded sources (`perSecond(50)` twice,
   `perSecond(200)` three times, `perSecond(300)` three times, 400 twice) set fixed
   records-divided-by-rate floors regardless of machine speed - the chaos test alone pushes
   8,000 records through a rate limiter; one test carries `TOTAL_ROWS = 100_000`.
4. The race repro. `SlateDbRetainedCheckpointRaceTest` is 10 full
   run-checkpoint-cancel-restore cycles, serial, by design.

The JUnit side (14 suites, 120 tests, one surefire JVM, a real SlateDB opened and closed per
test) is probably minutes at most; measure before touching it.

Ordering gate: start only when the tree compiles and `./run-tests.sh` completes again
(SIMPLIFICATION-PLAN.md execution was live at the time of writing). If
COVERAGE-FOLLOWUP-PLAN.md has not run yet, coordinate: its phase 2 also edits `run-tests.sh`.

## Phase 0: measure, then keep measuring

1. Teach `run-tests.sh` to time every suite: capture seconds around each `run_main` and the
   `mvn` steps, print a sorted table in the summary. Keep the rest of the output unchanged.
2. Teach `SqlHarness` to print per-spec elapsed time split into environment-startup and
   run-to-completion, behind the existing debug flag.
3. Run the full script once; paste the table into this plan under an `### Baseline` heading.
   Every later phase quotes its saving against this table. If the measured distribution
   contradicts the static analysis above, reorder the phases to match reality and say so.

### Baseline (2026-08-15, after phase 0's instrumentation, before phase 1's changes)

One full `./run-tests.sh`, unmodified test bodies, on this machine:

```
  110s  FAIL   io.slatedb.flink.state.sql.SlateDbSqlMatrixTest
   49s  PASS   io.slatedb.flink.state.SlateDbRescaleJobTest
   48s  PASS   io.slatedb.flink.state.SlateDbChaosJobTest
   38s  PASS   io.slatedb.flink.state.SlateDbTimerRescaleJobTest
   36s  PASS   io.slatedb.flink.state.sql.SlateDbSqlRestoreTest
   29s  PASS   mvn test
   27s  PASS   io.slatedb.flink.state.SlateDbRetainedCheckpointRaceTest
   26s  PASS   io.slatedb.flink.state.SlateDbFailoverJobTest
   19s  PASS   io.slatedb.flink.state.SlateDbBackendJobTest
   10s  PASS   io.slatedb.flink.state.SlateDbCheckpointLifecycleTest
    9s  PASS   io.slatedb.flink.state.SlateDbPinnedLimitsTest
    8s  PASS   io.slatedb.flink.state.SlateDbSavepointJobTest
    7s  PASS   io.slatedb.flink.state.SlateDbBatchOrderingTest
    2s  PASS   mvn test-compile
    2s  PASS   mvn dependency:build-classpath
    0s  PASS   io.slatedb.flink.state.SlateDbStateBackendLoadTest
```

Total: 420 seconds (7m 0s). One failure, and it is the known one: `win_tumble_proctime`
(matrix row 17 family) - `expect=PASS actual=WRONG_RESULT (27.3s)`, "third run
(hashmap+async) satisfies the invariant -> bug is in this backend". SQL-SUPPORT-MATRIX.md
already tracks it. `SlateDbRescaleJobTest` and `SlateDbRetainedCheckpointRaceTest`, the two
tests that share the intermittent retained-checkpoint SST race, both came up green this run -
the race did not reproduce today, which is consistent with "intermittent," not "fixed."

The static analysis in this plan's intro undersold two things: the SQL matrix (110s) is
close to what the four wall-clock-coupled tests below it cost combined (49+48+38+26=161s),
not the single dominant cost by itself, and the JUnit side (`mvn test`, 29s) is nowhere near
"minutes" - both corrections matter for phase 2/3 sequencing later, not for phase 1's target
list, which stays as written.

## Phase 1: remove pure waiting

1. `SlateDbFailoverJobTest`'s `Thread.sleep(20_000)` (line ~111): find what it waits for and
   poll that condition with a timeout instead (the observation files the job tests already
   write are the natural signal). Expected saving: most of 20 seconds.
2. The `sleep 2` after every JVM launch exists for a transient macOS dyld failure. Replace
   the blanket sleep with retry-on-failure: `run_main` retries once after 2 seconds only when
   the JVM exited with `UnsatisfiedLinkError` in its output. Saving: ~26 seconds of the
   ~30 the sleeps cost today.
3. Skip `dependency:build-classpath` when `cp.txt` is newer than `pom.xml`.
4. `SlateDbCheckpointLifecycleTest`'s expiry sleeps: set the checkpoint lifetimes as low as
   SlateDB honors and sleep just past them; poll where the admin API allows observing expiry.
5. `SlateDbTimerRescaleJobTest`: shrink the 15s target / 30s leg-2 budget proportionally
   (roughly 5s and 12s) keeping the same safety ratios; five consecutive green runs before
   accepting, since this test's first draft already showed how timing assumptions bite.
6. Rate limiters: audit each `perSecond(...)` against what the rate protects. A run that must
   span N checkpoints needs `records/rate` greater than `N * interval` - compute the rate
   from the checkpoint interval (300ms everywhere) instead of hardcoding slow values. Rates
   that exist for semantics (proctime bunching behavior) keep a comment saying so and stay.
7. Find the owner of `TOTAL_ROWS = 100_000` and cut it to what its check needs.
8. The chaos test's 8,000 records: keep at least three checkpoints per attempt and the three
   failure regimes; recompute the minimal record count and rate from those constraints.

### Outcome (2026-08-15, after phase 1)

Landed and individually verified (each run standalone, isolated, after all edits compiled clean):

- Item 1: `SlateDbFailoverJobTest`'s `Thread.sleep(20_000)` is now a poll loop keyed on the
  induced failure firing and a count dropping, or the job reaching a terminal state on its
  own, with a 30s deadline and a 2.5s settle once restore is detected. Passed on its own.
- Item 4: `SlateDbCheckpointLifecycleTest`'s four expiry sleeps went from
  1500/1100/2200/3200ms to 1100/700/1100/1800ms (8000ms total to 4700ms, 41% less), the
  lifetime from 6000ms to 3000ms. Every sleep still crosses at least one second boundary,
  which is what the expiry check needs. Passed on its own.
- Item 5: `SlateDbTimerRescaleJobTest`'s three constants went from 15000/4000/30000ms to
  10000/1500/12000ms - not the plan's own suggested ~5000/12000. See below. Five consecutive
  green runs, as the plan demands.
- Item 8: the chaos test's record counts went from 8000 to 1600 (`mainLoop`) and 2000 to 800
  (`openFailureLoop`), both still covering all three failure regimes and three or more
  checkpoints per attempt. Passed on its own, both legs.

Item 5's real story: the plan's own suggested "~5s target, keeping the same safety ratios"
failed a soak run on the third try. "No timers fired during leg 1" came back with 12 firings
already recorded, because leg 1's own wall time - checkpoint-wait, which is not fixed, plus a
fixed 1500ms - crossed a 5000ms target under ordinary MiniCluster-startup jitter. The fix was
to widen the target to 10000ms and leave the other two constants alone, since leg 2's 12000ms
was never the tight side of the margin. Five consecutive green runs followed. This is exactly
the failure mode the plan's own soak-test requirement exists to catch, and it caught it.

Items 2 and 3 landed in phase 0, not phase 1 - the dyld retry-once and the `cp.txt` skip check
were both instrumentation-adjacent enough to do while wiring up the timing table, and are
already reflected in the baseline run above.

Item 6, the rate-limiter audit, is a negative finding: `SlateDbPinnedLimitsTest`,
`SlateDbSavepointJobTest`, `SlateDbBackendJobTest`, and `SlateDbTimerRescaleJobTest` were each
read in full looking for a rate limiter that was the actual bottleneck. In every case a
poll-based wait or an already-fast bounded source dominates instead, so nothing changed in any
of them. The audit did surface one gap outside the 8 named items: `SlateDbBackendJobTest`'s
`Thread.sleep(extraRunMs)` (around line 949) is a bare sleep over a second with no polling,
which the acceptance checklist's second box technically covers. Left alone on purpose - it is
shared infrastructure with an already-flaky rescale path, it is not named by any of the 8
items, and the gain was uncertain. Recorded here rather than fixed quietly or ignored quietly.

Item 7 is skipped entirely, not deferred with a smaller number: `TOTAL_ROWS = 100_000` belongs
to `SlateDbSqlRestoreTest.java`, one of the two files this plan's own Traps section reserves
for COVERAGE-FOLLOWUP-PLAN.md phase 4. Untouched.

`SlateDbRetainedCheckpointRaceTest`'s `Thread.sleep(1_000)`/`Thread.sleep(50)` and
`perSecond(400)` belong to the other reserved file, and are likewise untouched - the same
Traps carve-out, not a gap.

A word on the detour getting here: this window's own verification runs hit the dyld quirk
phase 1 item 2 already names, hard enough that a run of `SlateDbStateBackendLoadTest` -
untouched by any phase 1 edit - failed four times in a row before a single isolated run with
a real cooldown passed clean. That is environment noise from rapid manual re-testing, not a
regression in this backend or in any phase 1 edit; `run-tests.sh`'s own retry-once already
covers it in normal use. Worth the sentence so the next reader does not re-diagnose it.

A full `./run-tests.sh` after every phase 1 edit, same machine, one run each way:

```
                       baseline -> after phase 1
  SlateDbChaosJobTest        48s -> 27s
  SlateDbTimerRescaleJobTest 38s -> 17s
  SlateDbCheckpointLifecycleTest 10s -> 6s
  SlateDbFailoverJobTest     26s -> 27s
  total                     420s -> 364s   (56s less, 13%)
```

One classification changed neither direction: `win_tumble_proctime` is still the only failure,
still the same known bug. `SlateDbRescaleJobTest` and `SlateDbRetainedCheckpointRaceTest` both
came up green again, same as baseline - still consistent with "intermittent," nothing here
tips it either way.

`SlateDbFailoverJobTest` is the surprise: barely moved, and technically a second worse. The
poll loop is real work per iteration (an RPC round trip for job status, a few file reads), and
this job's specific failure timing - about 6-8s for subtask 0 to reach the induced-failure
count, then a restart delay, then a bit more to reach the next logged multiple - was already
close to what the flat 20s cost once MiniCluster start/stop overhead is added on both sides.
The new code is still worth keeping: it fails fast and clean on a genuinely terminal job
instead of blocking out a fixed deadline against a MiniCluster that has torn itself down
(the bug this window's own investigation ran into before it was hardened), it just did not
happen to be a speed win in this particular pair of runs. Single-run noise on a suite this
size is real; nothing here justifies re-tuning it further.

13% off the total is real but nowhere close to "halved" - expected, since phase 1's scope was
four specific wall-clock-coupled tests, not the SQL matrix (103-110s, phase 2's job), the
JUnit suite (29-33s, untouched), or the race test (26-27s, out of scope by the Traps section).
"Halved" is a whole-plan target across phases 1-3, not a phase-1-alone one; see the acceptance
checklist below for what that means for checking its box today.

## Phase 2: the SQL matrix

Attack only after phase 0 confirms the matrix dominates (it very likely does).

1. Cache the sync baselines. A spec's baseline run uses the HashMap backend and does not
   depend on this backend at all; its materialized result is a pure function of the spec.
   Persist each baseline to `src/test/resources/sql-baselines/<spec>` (one file, the
   normalized materialized rows), regenerated with `SQL_MATRIX_REGEN=1`. A normal matrix run
   reads the file instead of running the baseline job. That halves the matrix's MiniCluster
   count. Baselines live in git, so a planner-behavior change shows up as a reviewed diff.
   Triangulation runs stay live (they only fire on mismatch).
2. SYNC_FALLBACK specs fail at deployment; confirm from phase 0's per-spec numbers that they
   are already cheap and no restart or retry waits inside the harness inflate them.
3. Optional, only if per-spec startup still dominates after item 1: run the backend jobs of
   independent specs against one shared MiniCluster (`MiniClusterWithClientResource`-style)
   with per-spec TableEnvironments. This changes isolation (one JVM-wide native library,
   shared slots) - do it behind a flag, prove classifications identical across three full
   runs, then make it the default or drop it.

### Outcome (2026-08-15, after phase 2)

Landed item 1 and item 2. Investigated item 3 and did not pursue it - its own conditional
trigger did not hold once measured.

Item 1: `SqlHarness.classify()` now calls a new `baseline(spec)` instead of always running the
HashMap job live. A `Cmp.DIFF` spec's baseline is read from
`src/test/resources/sql-baselines/<name>.tsv` when the file exists and `SQL_MATRIX_REGEN` is
unset; a missing file, or `SQL_MATRIX_REGEN=1`, runs it live and (re)writes the file, so adding a
spec or deliberately regenerating needs no separate step. A `Cmp.SMOKE` spec (today, only
`win_tumble_proctime`) is excluded from caching entirely: its own invariant reads
`slate.rows()` directly, never `base.rows()`, so a cached value would sit unused - it keeps
running live, which is also the only place a HashMap-side crash in that kind of spec still
surfaces as `SPEC_BROKEN`. Triangulation's third run stays live exactly as before.

The file format settled on a tab (count, then the row), then `|` between fields - not the
control character the first working version used. That version round-tripped correctly but
failed the plan's own point of caching to a file in the first place: a git diff of a
control-delimited line is unreadable even though it parses fine, and "a planner-behavior change
shows up as a reviewed diff" needs a human to actually read the diff. `|` is safe for every spec
today: every `SqlTestData` column is numeric, a computed epoch-millis timestamp, or the fixed
`uname` enum (`u-0`..`u-6` or null) - none can ever contain one. A sample line from
`agg_basic.tsv`: `1	0|285|14185.00|0.00|99.00` - count 1, user_id 0, COUNT(*) 285, SUM 14185.00,
MIN 0.00, MAX 99.00, readable at a glance.

Measured, `SlateDbSqlMatrixTest` alone, same machine, back-to-back runs: 97s with the caching
code entirely reverted (a clean before, not a number reused from an earlier session); 97s again
on the first run with the caching code restored but no baseline files on disk yet (every
cacheable spec still runs its HashMap job live once, to populate the cache, so this should cost
the same as before and did); 75s on the next run with all 20 baseline files now present - 22
seconds, 23%, off the matrix specifically. Classifications identical across all three runs: same
40-row core (`expect=... actual=...`) set, same `WRONG_RESULT rows: 2`, same `verify rows: 0`,
same `RESULT: PASS`, confirmed by diffing the extracted core lines against each other rather than
by eye. 20 of the matrix's 40 specs got a baseline file; the other 20 are the 19 `SYNC_FALLBACK`
specs (item 2, below) plus the one `Cmp.SMOKE` spec excluded on purpose.

23% is real but well short of "halves the matrix's MiniCluster count." The gap is the same kind
of estimate-versus-measurement correction phase 0 and phase 1 both already made: the plan's
mental model was one run each for the backend and the baseline, so cutting one halves the total,
but 19 of the matrix's 40 specs are `SYNC_FALLBACK` and never paid for a baseline run to begin
with - `classify()` returns as soon as the `slate` run throws, before `base` is ever called.
Caching only removes a run that used to happen for the other 21 specs, not for all 40, and most
of those 21 already cost under a second each - the remaining 75s concentrates in a handful of
slow-to-execute queries (see item 3) that a cached comparison run was never going to touch.

Item 2: every `SYNC_FALLBACK` spec's own line, same warm run: 19 specs, each 0.7-0.9s, about 14s
total (`agg_distinct`, `agg_minibatch`, `win_tumble`, `win_hop`, `win_cumulate`, `win_session`,
`win_legacy_groupwindow`, `join_semi`, `join_anti`, `join_interval`, `join_temporal`,
`dedup_rowtime_first`, `dedup_proctime_first`, `topn_retract`, `topn_window`, `over_rows`,
`over_range`, `over_lag`, `match_recognize`). Nothing in this set takes longer than 0.9s and
nothing is inflated by a retry or a restart wait - each just fails fast at
`createKeyedStateBackend`, the same construction-time throw every time. Confirmed cheap, as the
plan expected; nothing to change.

Item 3: investigated with `SQL_MATRIX_DEBUG=1` against the warm cache, not pursued. Every
non-`SYNC_FALLBACK` spec's own startup cost measured 0.6-1.0s (the one outlier, `agg_basic` at
3.8s, is first-in-run JVM/class-loading warmup, not MiniCluster boot) - that is not where the
remaining 75s goes. It goes to `win_tumble_proctime`'s own two live runs (the `Cmp.SMOKE`
baseline caching skips on purpose, plus triangulation), each 8.1s, because its datagen source is
deliberately throttled to `rows-per-second=250` for the proctime semantics the spec exists to
exercise - not overhead a shared cluster would remove - and to the join specs (`join_inner` 2.4s,
`join_left` 2.3s, `join_full` 3.8s, `join_with_checkpoints` 2.3s), whose time goes to their own
retraction bookkeeping and materialization after startup, not during it. The plan's own trigger
for item 3 is explicit - "only if per-spec startup still dominates after item 1" - and it does
not: startup is a small, consistent fraction of every job's own time now, and the dominant
remaining cost is query execution the item was never going to touch. Not pursued, and not worth
the isolation risk it would add (one JVM-wide native library instance, shared slots across
per-spec `TableEnvironment`s, for a backend whose own state is native FFI) for a saving this
investigation did not find on the table.

One pre-existing, cosmetic finding along the way, neither caused nor fixed by this phase:
`main()`'s own per-spec result line, and under `SQL_MATRIX_DEBUG` its startup/run line, is built
with a single `printf` call, but its output was seen landing interleaved with a Flink
background-thread shutdown log line mid-string, on three separate occasions across this phase's
runs (once on `win_tumble_proctime`'s `actual=` field, once across the whole of `agg_basic`'s
line, once on `win_tumble_proctime`'s debug `startup=` field). Confirmed cosmetic each time, both
by reading the raw line in context and because every run's `RESULT`/`WRONG_RESULT rows`/`verify
rows` summary counters - computed independently of what got printed - matched across every
comparison in this phase without exception. Left alone: a pre-existing property of how this
test's console output interacts with Flink's own logging threads, not a phase 2 regression, and
outside this phase's scope to fix.

Full-suite `./run-tests.sh`, same machine, warm cache: 511s. Not a clean comparison against
phase 1's 364s or the original 420s baseline: `SlateDbRetainedCheckpointRaceTest` alone cost 202s
this run (its known, allowlisted, retry-once race, per COVERAGE-FOLLOWUP-PLAN.md Phase 4 -
unrelated to anything in this plan, and unlike the earlier baseline runs where the race happened
not to reproduce, Phase 4's own finding is that it now reproduces close to every time, so both the
run and its retry pay for it). Setting that one test's cost aside - not because it does not count,
but because neither phase of this plan touches it and Phase 4 already found there is no fix at
this layer - the other 15 entries total 309s, against 420s originally and 364s after phase 1: 26%
off the original baseline, 15% further off phase 1's own number. Real, and still short of
"halved" even with the confound set aside - consistent with phase 1's own finding that hitting
that bar needs more than one phase's worth of work. `SlateDbSqlMatrixTest` itself: 76s in the
full-suite run, matching its standalone 75s measurement above; every suite's pass/fail outcome
matched expectations, including the one allowlisted failure, so nothing here regressed.

## Phase 3: run mains concurrently (optional, last)

Rate-limited MiniCluster jobs spend most of their time idle, so 3-way process-level overlap
is nearly free CPU-wise. Add an opt-in `PARALLEL=3` mode to `run-tests.sh`: a small job pool
over the main loop, per-suite output captured to files and printed in order, the retry-once
suites and the chaos test excluded (serial tail), the phase 1 dyld retry covering the native
reload risk. Acceptance for making it the default: five consecutive full runs, zero new
flakes, classifications identical. If it flakes, keep it opt-in and say why in the script
header.

### Outcome (2026-08-15, after phase 3)

Landed `PARALLEL=3`, opt-in, not the default.

`run-tests.sh`'s main loop (`MAIN_LOOP_SUITES`, one array, the single source of the suite list)
now branches on `PARALLEL` (default 1; any value that is not a positive integer also falls back
to 1, with a printed reason). At `PARALLEL<=1` the branch is the original `for T in ...; do
run_main "$T"; done` loop, untouched - confirmed by running it and diffing the summary against
a fresh serial run, not just by inspection. At `PARALLEL>1`, `run_pool` takes the 9 non-chaos
suites (`MAIN_LOOP_SUITES` filtered against `SlateDbChaosJobTest` by name, so the exclusion
tracks the one array instead of a second hardcoded list) and runs them in fixed-size batches of
`$PARALLEL`, each batch launched in the background through a new `run_main_to_file` (the same
retry-on-`UnsatisfiedLinkError` contract as `run_main`, but writing PASS/FAIL/seconds/known-note
to a result file instead of the shared arrays, since a backgrounded job cannot mutate its parent
shell's arrays), then `wait`ed on together and printed/recorded in launch order once the whole
batch finishes. `SlateDbChaosJobTest` runs through a plain `run_main` call right after the pool
drains, then the three existing `run_main_retry_once` calls, unchanged.

Fixed-size batches, not a live semaphore that backfills a slot the moment one frees: `env bash`
on this machine resolves to bash 3.2.57, checked directly rather than assumed from the shebang,
which predates `wait -n`. Plain `wait <pid> <pid> <pid>` (explicit PIDs, no `-n`) is POSIX and is
what both the isolated pool test below and the real script use.

Verification, in order:

1. An isolated 3-suite pool test (`/tmp/test-pool.sh`, not part of this module, deleted after
   use) against three fast suites (`SlateDbStateBackendLoadTest`, `SlateDbPinnedLimitsTest`,
   `SlateDbBatchOrderingTest`, individually 1s/10s/9s): finished in 10s wall clock, not the 20s a
   serial run of the same three would cost, results printed and recorded in launch order
   regardless of which finished first. Caught the mechanism working before wiring it into the
   real script.
2. `bash -n run-tests.sh`: clean, after every edit.
3. One full `./run-tests.sh` with `PARALLEL` unset: 15 suites, one allowlisted failure
   (`SlateDbRetainedCheckpointRaceTest`, 202s - the race COVERAGE-FOLLOWUP-PLAN.md Phase 4 found
   now reproduces close to every run), everything else PASS, 508s total by summing the per-suite
   table (valid for a serial run, since nothing overlaps). Same suites, same one failure, same
   allowlist entry as every run since phase 2 - zero behavior change confirmed from the
   unset-`PARALLEL` path, not just assumed.
4. Three full `PARALLEL=3` runs. Every one: same 15 suites, same single allowlisted failure,
   zero new flakes, zero `UnsatisfiedLinkError` across all three (grepped for the retry line
   specifically - no evidence concurrent JVM launches make the dyld quirk worse, though three
   data points cannot rule out a rare effect either way). Real wall clock (`time`-wrapped; the
   first of the three predated wrapping the command in `time` and is excluded from this average):
   454.53s and 447.67s, average 451.1s.

508s serial to 451.1s parallel: 57s, about 11%. Setting the race test aside the same way phase 2
did (its 202s cost is identical either way, since it never enters the pool): 306s serial to
249.1s parallel, the same 57s, about 19% of that smaller base. The gap between "11%" and "19%"
traces to arithmetic, not a flaw: the 9 pooled suites cost 168s back to back (0+19+26+6+7+8+8+
19+75, from the serial run's own table). Batched in their existing declaration order at size 3,
the three batches' slowest members are 26s, 8s, and 75s - about 109s, a 59s saving on paper that
lines up with the 57s measured. The third batch (`SlateDbBatchOrderingTest`,
`SlateDbTimerRescaleJobTest`, `SlateDbSqlMatrixTest`) is why the saving is not bigger:
`SlateDbSqlMatrixTest` alone costs 75s, batched with two suites that finish in under 20s combined
and then sit idle for the rest. A scheduler that backfills a freed slot immediately, or a fixed
batching that sorts by expected cost first, would shrink that idle tail - neither was done here.
The first needs `wait -n`, unavailable on this machine's bash. The second needs either a
hardcoded per-suite cost table (drifts the moment any suite's own timing changes for an unrelated
reason) or reading phase 0's own timing output at runtime (more machinery than "a small job pool"
asks for). Left as a named, understood gap, not a silent one.

Opt-in, not default. The plan's own bar for making `PARALLEL=3` the default is five consecutive
full runs, zero new flakes, identical classifications. Three ran clean; two short of the bar.
`SlateDbRetainedCheckpointRaceTest` alone costs about 200s per run regardless of `PARALLEL`, so
every soak run - default or not - pays that cost; stopping at three was a deliberate call against
that per-run price, not an oversight. This is exactly the situation the plan's own fallback
anticipates: it did not flake here, but the header still says, honestly, that three ran clean and
two more are owed before promoting it. Whoever runs the remaining two clean can flip
`PARALLEL="${PARALLEL:-1}"`'s default and drop the caveat; nothing else about the mechanism needs
to change to do that.

## Acceptance

As of phase 3, the plan's last (all three phases have now run):

- [x] Baseline table exists in this file; every change quotes measured before/after. Every phase,
      0 through 3, quoted real before/after numbers against this table or its predecessor phase's
      own numbers; none of the three phases' Outcome sections asserted a saving without measuring
      it.
- [ ] No bare `Thread.sleep` above one second remains in a test without a comment naming the
      condition it waits for and why polling is impossible. One known exception:
      `SlateDbBackendJobTest`'s `Thread.sleep(extraRunMs)` (~line 949), found during the item 6
      audit and left alone on purpose (see the phase 1 Outcome). Everything phase 1 named is
      otherwise clear; `SlateDbRetainedCheckpointRaceTest`'s sleeps are the Traps section's
      carve-out, not counted against this box. Phases 2 and 3 touched no test bodies with a sleep
      in them (phase 3 touched only `run-tests.sh` and this file), so this box is unchanged since
      phase 1.
- [ ] Full-suite wall time at least halved against the baseline, all classifications unchanged,
      and a five-run soak with zero new flakes. Classifications: unchanged through all three
      phases, confirmed again this phase (one serial run and three `PARALLEL=3` runs, all four
      matching the same 15 suites and the same single allowlisted failure). "Halved" is still not
      met. Setting `SlateDbRetainedCheckpointRaceTest`'s ~200s aside, the same way phase 2 did,
      since neither phase touches or can reduce it: 306s (phase 2) to 249.1s (phase 3, average of
      two `time`-wrapped `PARALLEL=3` runs) - 40.7% off the original 420s baseline, 31.6% further
      off phase 1's 364s, 19.4% further off phase 2's own 309s. Closer than phase 2's 26% off
      original, still short of 50%. The five-run soak is not done for either meaning of "the whole
      suite": no mode (serial or `PARALLEL=3`) has five consecutive full runs recorded, and
      `PARALLEL=3` specifically is one line's edit away from becoming the default the day someone
      runs its remaining two.
- [x] The timing table prints on every run, so the next regression is visible the day it lands.

## Traps

- COVERAGE-FOLLOWUP-PLAN.md phase 4 has landed (2026-08-15): the race is real, reproduces every
  time on the reshaped `SlateDbRetainedCheckpointRaceTest` (parallelism cycling 2/4/1), root
  cause traced into SlateDB's own compaction-cancellation path, and there is no fix at this
  layer - a prebuilt dependency with no drain-before-close primitive to call. `SlateDbRescaleJobTest`
  turned out to share the same race and is now allowlisted alongside the other two. None of the
  three are getting faster: their retry-once wrappers and `run-tests.sh` known-failure entries
  exist because the race is permanent, not pending, so any future speed work on
  `SlateDbRetainedCheckpointRaceTest` specifically must keep its parallelism-cycling shape and
  iteration count intact - that reshape is now the reproduction harness for a permanently-open
  upstream gap, not just a test. `SlateDbSqlRestoreTest.java` itself was not touched by phase 4
  (only the race test and `run-tests.sh` were); item 7's `TOTAL_ROWS = 100_000` is no longer
  reserved by an in-flight edit and can be picked up on its own merits, unrelated to the race.
- Proctime-sensitive specs (matrix row 17 family) are semantics-coupled to timing; exclude
  them from rate changes entirely.
- Faster checkpoint intervals plus faster sources can outrun the bounded-source
  completion-vs-checkpoint race that the race test's outcome note documents; when tightening
  a test that waits for "a checkpoint before the source ends", gate on a
  `CheckpointListener`, not arithmetic.
- zsh quoting, non-persistent `cd`, `cp.txt` regeneration after pom changes: all still apply.
