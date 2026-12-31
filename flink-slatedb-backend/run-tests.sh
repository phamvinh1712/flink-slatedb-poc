#!/usr/bin/env bash
# Runs every test in this module: the thirteen main()-style suites, then the Phase 3 JUnit suite.
# TEST-PLAN.md §9. Needs JDK 23+, Maven, and (on the first run, or after a pom change) network
# access to fetch dependencies.
#
# This intentionally does not abort on the first failing suite (no `set -e` around the test
# loop): every suite runs, and the summary at the end says what passed and what did not. A
# failure that matches the known-failures allowlist below (suite name, its exact signature, the
# phase that removes the entry) prints in its own loud block and does not fail the run; anything
# else - a new suite, or the same suite failing a different way - still exits 1
# (COVERAGE-FOLLOWUP-PLAN.md Phase 2). This script never silently goes green on a genuinely new
# regression.
#
# PARALLEL=3 (TEST-SPEED-PLAN.md Phase 3): runs the main loop's non-chaos suites through a small
# job pool instead of one at a time. Opt-in, not default: three consecutive full runs at
# PARALLEL=3 came back with identical classifications and zero flakes, short of the five-run bar
# this phase's own plan sets for making it the default. Promote it once that soak is done, not
# before. Unset, or PARALLEL=1, is the original serial behavior, byte-for-byte.
set -uo pipefail
cd "$(dirname "$0")"

now() { date +%s; }

echo "=== mvn test-compile"
T0=$(now)
mvn -q test-compile || { echo "test-compile failed - aborting"; exit 1; }
COMPILE_SECS=$(( $(now) - T0 ))

# Skipped once cp.txt is newer than pom.xml: the classpath is a pure function of the module's
# declared dependencies, so nothing changed since the last regeneration.
if [ -f cp.txt ] && [ cp.txt -nt pom.xml ]; then
  echo "=== cp.txt is newer than pom.xml, skipping dependency:build-classpath"
  CLASSPATH_SECS=0
  CLASSPATH_STATUS="SKIP"
else
  echo "=== regenerating cp.txt"
  T0=$(now)
  mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt -Dmdep.includeScope=test \
    || { echo "classpath build failed - aborting"; exit 1; }
  CLASSPATH_SECS=$(( $(now) - T0 ))
  CLASSPATH_STATUS="PASS"
fi

if [ ! -f native/libslatedb_uniffi.dylib ]; then
  mkdir -p native
  (cd native && unzip -oj \
    ~/.m2/repository/io/slatedb/slatedb-uniffi/0.18.1/slatedb-uniffi-0.18.1.jar \
    'darwin-aarch64/libslatedb_uniffi.dylib')
fi

CP="target/classes:target/test-classes:$(cat cp.txt)"
FLAGS="--enable-native-access=ALL-UNNAMED -Djava.library.path=native"

# Opt-in (TEST-SPEED-PLAN.md Phase 3): PARALLEL=3 runs the main loop's non-chaos suites through a
# small job pool instead of one at a time. Unset, or any value that is not a positive integer,
# means PARALLEL=1 - the original serial for-loop below, untouched.
PARALLEL="${PARALLEL:-1}"
case "$PARALLEL" in
  ''|*[!0-9]*)
    echo "PARALLEL='$PARALLEL' is not a positive integer - running serially (PARALLEL=1)"
    PARALLEL=1
    ;;
esac

NAMES=()
STATUS=()
DURATIONS=()
KNOWN=()

record() {
  NAMES+=("$1")
  STATUS+=("$2")
  DURATIONS+=("$3")
  KNOWN+=("")
}

record "mvn test-compile" "PASS" "$COMPILE_SECS"
record "mvn dependency:build-classpath" "$CLASSPATH_STATUS" "$CLASSPATH_SECS"

# Known-failures allowlist (COVERAGE-FOLLOWUP-PLAN.md Phase 2, extended by Phase 4): a suite
# listed here is allowed to fail, but only with a signature named below - a different failure in
# the same suite is still a new regression and still exits 1. All three suites print the failing
# exception's full cause chain via printStackTrace before this script ever sees their output, so
# all three signatures below are grep-able even several causes deep.
#
# One race, three observed shapes (a live-verification run of this allowlist, 2026-08-15, hit the
# second and third the first time, not the first - see COVERAGE-FOLLOWUP-PLAN.md Phase 2's Outcome
# note before assuming the first pattern alone is enough):
#  1. an SST a compaction dropped while a checkpoint still referenced it: "<sst>.sst not found".
#  2. a checkpoint whose own completion the race delayed past the test's wait window - each test
#     has its own "no checkpoint ..." check for this (SlateDbSqlRestoreTest's says "...but no
#     checkpoint landed afterward", SlateDbRetainedCheckpointRaceTest's "no checkpoint landed before
#     cancellation", SlateDbRescaleJobTest's "no checkpoint from <label>" - same family, different
#     wording per test; only the first two literally contain "no checkpoint landed", but
#     SlateDbRescaleJobTest's own crash-loop always also logs shape 1 first, so the pattern still
#     matches it without needing a fourth alternative).
#  3. a checkpoint directory itself gone by the time a restore needed it: "Cannot find checkpoint or
#     savepoint file/directory".
# Removed the day COVERAGE-FOLLOWUP-PLAN.md Phase 4 fixes the race.
KNOWN_FAILURE_SUITE=(
  "io.slatedb.flink.state.sql.SlateDbSqlRestoreTest"
  "io.slatedb.flink.state.SlateDbRetainedCheckpointRaceTest"
  "io.slatedb.flink.state.SlateDbRescaleJobTest"
)
KNOWN_FAILURE_PATTERN=(
  '\.sst[^ ]* not found|no checkpoint landed|Cannot find checkpoint or savepoint file'
  '\.sst[^ ]* not found|no checkpoint landed|Cannot find checkpoint or savepoint file'
  '\.sst[^ ]* not found|no checkpoint landed|Cannot find checkpoint or savepoint file'
)
KNOWN_FAILURE_NOTE=(
  "retained-checkpoint race (COVERAGE-FOLLOWUP-PLAN.md Phase 4 removes this entry)"
  "retained-checkpoint race (COVERAGE-FOLLOWUP-PLAN.md Phase 4 removes this entry)"
  "retained-checkpoint race, caught live in this test's 4-into-2 leg (COVERAGE-FOLLOWUP-PLAN.md Phase 4 removes this entry)"
)

# Empty when $T has no allowlist entry, or has one but $OUTFILE doesn't match its pattern (a
# different failure in an allowlisted suite must still count as new). The matching note otherwise.
known_failure_note() {
  local T="$1"
  local OUTFILE="$2"
  local i
  for i in "${!KNOWN_FAILURE_SUITE[@]}"; do
    if [ "${KNOWN_FAILURE_SUITE[$i]}" = "$T" ] && grep -qE "${KNOWN_FAILURE_PATTERN[$i]}" "$OUTFILE"; then
      echo "${KNOWN_FAILURE_NOTE[$i]}"
      return
    fi
  done
}

# Back-to-back loads of the SlateDB native library from separate processes have been observed to
# intermittently fail to find it (UnsatisfiedLinkError on the very next launch, gone on retry
# after a couple of seconds - a macOS dyld timing quirk, not anything in this module). Retried
# once, only on that specific failure, rather than a blanket sleep after every launch.
run_main() {
  local T="$1"
  echo "=== $T"
  local START=$(now)
  local TMPFILE=$(mktemp)
  java $FLAGS -cp "$CP" "$T" 2>&1 | tee "$TMPFILE"
  local RC=${PIPESTATUS[0]}
  if [ "$RC" -ne 0 ] && grep -q "UnsatisfiedLinkError" "$TMPFILE"; then
    echo "--- retrying $T once (transient native-library load failure)"
    sleep 2
    : > "$TMPFILE"
    java $FLAGS -cp "$CP" "$T" 2>&1 | tee "$TMPFILE"
    RC=${PIPESTATUS[0]}
  fi
  local ELAPSED=$(( $(now) - START ))
  if [ "$RC" -eq 0 ]; then
    record "$T" "PASS" "$ELAPSED"
  else
    record "$T" "FAIL" "$ELAPSED"
    local LAST=$((${#STATUS[@]} - 1))
    KNOWN[$LAST]=$(known_failure_note "$T" "$TMPFILE")
  fi
  rm -f "$TMPFILE"
}

# Same retry-on-UnsatisfiedLinkError contract as run_main, but writes PASS/FAIL, elapsed seconds,
# and the known-failure note (if any) to $3 as one tab-separated line instead of mutating
# NAMES/STATUS/DURATIONS/KNOWN directly - a job backgrounded by run_pool cannot write to its
# parent shell's arrays, only to files. No live tee: several JVMs interleaved at the terminal is
# unreadable, and run_pool prints every captured file in launch order once its batch finishes.
run_main_to_file() {
  local T="$1"
  local OUTFILE="$2"
  local RESULTFILE="$3"
  local START=$(now)
  java $FLAGS -cp "$CP" "$T" > "$OUTFILE" 2>&1
  local RC=$?
  if [ "$RC" -ne 0 ] && grep -q "UnsatisfiedLinkError" "$OUTFILE"; then
    sleep 2
    : > "$OUTFILE"
    java $FLAGS -cp "$CP" "$T" > "$OUTFILE" 2>&1
    RC=$?
  fi
  local ELAPSED=$(( $(now) - START ))
  if [ "$RC" -eq 0 ]; then
    printf 'PASS\t%s\t\n' "$ELAPSED" > "$RESULTFILE"
  else
    printf 'FAIL\t%s\t%s\n' "$ELAPSED" "$(known_failure_note "$T" "$OUTFILE")" > "$RESULTFILE"
  fi
}

# Runs $2.. in fixed-size batches of $1 concurrent JVMs - not a live semaphore backfill, since the
# only bash guaranteed on this machine's PATH is 3.2 and predates `wait -n`. A straggler holding up
# the next batch's start is a real cost, but small against 9 suites in batches of 3. Every batch's
# suites are printed and recorded in launch order only after the whole batch finishes.
run_pool() {
  local N="$1"
  shift
  local -a TARGETS=("$@")
  local total=${#TARGETS[@]}
  local start=0
  while [ "$start" -lt "$total" ]; do
    local -a BATCH=()
    local -a OUTFILES=()
    local -a RESULTFILES=()
    local -a PIDS=()
    local end=$(( start + N ))
    if [ "$end" -gt "$total" ]; then end=$total; fi
    local i
    for (( i = start; i < end; i++ )); do
      BATCH+=("${TARGETS[$i]}")
    done
    for T in "${BATCH[@]}"; do
      local OUTFILE=$(mktemp)
      local RESULTFILE=$(mktemp)
      OUTFILES+=("$OUTFILE")
      RESULTFILES+=("$RESULTFILE")
      run_main_to_file "$T" "$OUTFILE" "$RESULTFILE" &
      PIDS+=("$!")
    done
    wait "${PIDS[@]}"
    local j
    for (( j = 0; j < ${#BATCH[@]}; j++ )); do
      echo "=== ${BATCH[$j]}"
      cat "${OUTFILES[$j]}"
      local ST DUR KN
      IFS=$'\t' read -r ST DUR KN < "${RESULTFILES[$j]}"
      record "${BATCH[$j]}" "$ST" "$DUR"
      if [ -n "$KN" ]; then
        KNOWN[$((${#STATUS[@]} - 1))]="$KN"
      fi
      rm -f "${OUTFILES[$j]}" "${RESULTFILES[$j]}"
    done
    start=$end
  done
}

MAIN_LOOP_SUITES=(
  io.slatedb.flink.state.SlateDbStateBackendLoadTest
  io.slatedb.flink.state.SlateDbBackendJobTest
  io.slatedb.flink.state.SlateDbFailoverJobTest
  io.slatedb.flink.state.SlateDbCheckpointLifecycleTest
  io.slatedb.flink.state.SlateDbSavepointJobTest
  io.slatedb.flink.state.SlateDbPinnedLimitsTest
  io.slatedb.flink.state.SlateDbBatchOrderingTest
  io.slatedb.flink.state.SlateDbChaosJobTest
  io.slatedb.flink.state.SlateDbTimerRescaleJobTest
  io.slatedb.flink.state.sql.SlateDbSqlMigrationTest
  io.slatedb.flink.state.SlateDbRocksToSlateMigrationTest
  io.slatedb.flink.state.sql.SlateDbSqlMatrixTest
)

if [ "$PARALLEL" -le 1 ]; then
  for T in "${MAIN_LOOP_SUITES[@]}"; do
    run_main "$T"
  done
else
  echo "=== PARALLEL=$PARALLEL: main loop's non-chaos suites run in a pool, chaos test stays serial"
  POOL_SUITES=()
  for T in "${MAIN_LOOP_SUITES[@]}"; do
    if [ "$T" != "io.slatedb.flink.state.SlateDbChaosJobTest" ]; then
      POOL_SUITES+=("$T")
    fi
  done
  run_pool "$PARALLEL" "${POOL_SUITES[@]}"
  run_main "io.slatedb.flink.state.SlateDbChaosJobTest"
fi

# SlateDbSqlRestoreTest, SlateDbRetainedCheckpointRaceTest, and SlateDbRescaleJobTest share a
# known intermittent failure mode: a race in cleanup-on-close or compaction that does not fully
# protect the most recently retained checkpoint's SSTs once the job that produced them is gone
# (see either dedicated test's own javadoc). SlateDbRetainedCheckpointRaceTest is the small,
# dedicated repro for the same bug SlateDbSqlRestoreTest's SQL/4-into-1-merge leg and
# SlateDbRescaleJobTest's 4-into-2 leg each happen to also hit (COVERAGE-FOLLOWUP-PLAN.md Phase 4
# moved SlateDbRescaleJobTest here after catching it live in that same leg, same failure text).
# Retry each once before recording a failure, rather than either hiding it or making every run of
# this script flaky - all three lose this retry together once the underlying race is fixed, not
# one at a time. SlateDbRescaleJobTest can still fail this script on a *different* text (a silent
# count or state-id mismatch, no exception, nothing matching the pattern below) - that failure is
# real, unallowlisted, and belongs to whichever plan picks up COVERAGE-FOLLOWUP-PLAN.md Phase 4's
# still-open second finding about this test, not this one.
run_main_retry_once() {
  local T="$1"
  local REASON="$2"
  run_main "$T"
  local LAST=$((${#STATUS[@]} - 1))
  if [ "${STATUS[$LAST]}" = "FAIL" ]; then
    echo "--- retrying $T once ($REASON)"
    sleep 2
    local RETRY_START=$(now)
    local TMPFILE=$(mktemp)
    if java $FLAGS -cp "$CP" "$T" 2>&1 | tee "$TMPFILE"; then
      STATUS[$LAST]="PASS"
      NAMES[$LAST]="$T (after 1 retry)"
      KNOWN[$LAST]=""
    else
      KNOWN[$LAST]=$(known_failure_note "$T" "$TMPFILE")
    fi
    rm -f "$TMPFILE"
    DURATIONS[$LAST]=$(( DURATIONS[$LAST] + $(now) - RETRY_START ))
  fi
}

run_main_retry_once \
  "io.slatedb.flink.state.sql.SlateDbSqlRestoreTest" \
  "known intermittent checkpoint/compaction race"
run_main_retry_once \
  "io.slatedb.flink.state.SlateDbRetainedCheckpointRaceTest" \
  "known intermittent checkpoint/compaction race, same bug as SlateDbSqlRestoreTest's"
run_main_retry_once \
  "io.slatedb.flink.state.SlateDbRescaleJobTest" \
  "known intermittent checkpoint/compaction race, same bug as SlateDbSqlRestoreTest's, caught live in this test's 4-into-2 leg"

echo "=== mvn test (15 JUnit suites, 130 tests)"
T0=$(now)
if mvn -q test; then
  record "mvn test" "PASS" "$(( $(now) - T0 ))"
else
  record "mvn test" "FAIL" "$(( $(now) - T0 ))"
fi

echo
echo "=== summary"
FAILED=0
for i in "${!NAMES[@]}"; do
  printf '%-6s %s\n' "${STATUS[$i]}" "${NAMES[$i]}"
  if [ "${STATUS[$i]}" = "FAIL" ] && [ -z "${KNOWN[$i]}" ]; then
    FAILED=1
  fi
done

echo
echo "=== known failures (allowlisted - do not count against the exit code)"
HAS_KNOWN=0
for i in "${!NAMES[@]}"; do
  if [ -n "${KNOWN[$i]}" ]; then
    printf '%-6s %s - %s\n' "${STATUS[$i]}" "${NAMES[$i]}" "${KNOWN[$i]}"
    HAS_KNOWN=1
  fi
done
if [ "$HAS_KNOWN" -eq 0 ]; then
  echo "(none this run)"
fi

echo
echo "=== timing, slowest first"
for i in "${!NAMES[@]}"; do
  printf '%s\t%s\t%s\n' "${DURATIONS[$i]}" "${STATUS[$i]}" "${NAMES[$i]}"
done | sort -t $'\t' -k1,1 -rn | while IFS=$'\t' read -r dur status name; do
  printf '%5ss  %-6s %s\n' "$dur" "$status" "$name"
done

echo
if [ "$FAILED" -eq 0 ]; then
  if [ "$HAS_KNOWN" -eq 0 ]; then
    echo "ALL TEST SUITES PASSED"
  else
    echo "ALL TEST SUITES PASSED (see the known-failures block above for what's still allowlisted)"
  fi
else
  echo "SOME SUITES FAILED - a failure outside the known-failures block above is a new regression,"
  echo "not a currently-tracked issue. See SQL-SUPPORT-MATRIX.md's Notes section and the failing"
  echo "test's own javadoc/output for what is tracked today."
fi
exit $FAILED
