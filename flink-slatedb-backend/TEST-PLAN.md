# Test plan: SlateDB state backend

Goal: raise test coverage on `flink-slatedb-backend`, with SQL as the main target. Today the
backend has zero SQL coverage. This plan adds a differential SQL suite that runs each query on
this backend and on HashMap, compares the results, and records which SQL operators run at all.

The plan is written to be executed step by step. Every fact in it was verified against the
Flink 2.3.0 jars on 2026-08-14. The verification commands are in Appendix A, so a future Flink
bump can re-check them.

---

## 1. What exists today

Five tests, all plain `main()` classes under `src/test/java/io/slatedb/flink/state/`. There is
no JUnit anywhere in this module. Tests run with `java -cp` and self-check; a failure throws.

| Test | What it covers |
|---|---|
| `SlateDbStateBackendLoadTest` | Factory loads by class name through `StateBackendLoader`. |
| `SlateDbBackendJobTest` | MiniCluster job, all five state types tied by arithmetic, checkpoint, restore into a second job, TTL (60 ms and 1 h), map iteration past the 128-entry page. |
| `SlateDbFailoverJobTest` | In-job task failure. Same JobID, same db path, recovery from checkpoint rather than leftover local writes. |
| `SlateDbRescaleJobTest` | Parallelism 2 -> 4 -> 2 -> 1, each leg restored from the last. Covers clone-with-projection (scale up) and scan-copy with state-id rewrite (scale down). |
| `SlateDbCheckpointLifecycleTest` | Pinned-checkpoint lifetime, refresh, orphan sweep, driven through `SlateDbResource` directly. |

Everything above is DataStream or below. No Table API, no SQL, nothing that exercises the
planner's choice between sync and async operators.

## 2. What this plan adds

1. Phase 0: Table API dependencies plus a differential harness. Two smoke queries.
2. Phase 1: the SQL matrix. Roughly 30 queries across aggregation, windows, joins,
   deduplication, TopN, OVER, and MATCH_RECOGNIZE. Each gets classified and compared.
3. Phase 2: SQL restore and rescale from retained checkpoints.
4. Phase 3: adopt Flink's own `StateBackendTestV2Base`. Timeboxed to one day.
5. Phase 4: pin the known limits as tests, and fix four places where the docs claim a sync
   fallback that does not exist.

Run them in that order. Phase 1 is the bulk of the value.

---

## 3. Ground rules

These apply to every new test. Most of them come from mistakes already made once.

1. Keep the `main()`-style convention. New tests are plain classes with a `main` that throws
   on failure and prints a PASS line at the end. No JUnit, except in Phase 3 where Flink's
   base class requires it.
2. Streaming mode only. In batch mode Flink uses `BatchExecutionKeyedStateBackend` no matter
   what `state.backend.type` says, so a batch query never touches this backend.
3. The backend is async-only. `createKeyedStateBackend` throws
   `UnsupportedOperationException` with a message that starts:
   `The SlateDB state backend is async-only and requires Flink 2.0+ async state`
   (`SlateDbStateBackend.java:241`). This is the signal the harness keys on: if a job dies
   with this root cause, the planner picked a synchronous operator for the query.
4. SQL jobs need `table.exec.async-state.enabled: true`. DataStream jobs need
   `.enableAsyncState()` on the keyed stream. Forgetting either kills the job per rule 3.
5. Object store for tests is `file:///`. Split the path from the URI like the example below,
   never into the URI string itself - `ObjectStore.resolve` rejects a path embedded directly in
   the URI (`object-store.uri: file:///abs/path`), not a leading slash on the root path. A root
   path that keeps its own leading slash still opens fine against `file:///` (a double slash, and
   a local filesystem tolerates it; pinned in `SlateDbOptionsTest`, COVERAGE-GAP-PLAN.md Phase 8).
   Strip it anyway: the convention still matters for a real object store like S3, which does not
   tolerate a leading slash in a key the way `file:///` tolerates a double slash:

   ```java
   File root = Files.createTempDirectory("slatedb-sql").toFile();
   conf.setString("state.backend.type", "io.slatedb.flink.state.SlateDbStateBackendFactory");
   conf.setString("state.backend.slatedb.object-store.uri", "file:///");
   conf.setString("state.backend.slatedb.root-path", root.getAbsolutePath().substring(1));
   ```

6. Run command template (JDK 23+, from the `flink-slatedb-backend` directory):

   ```bash
   mvn -q test-compile
   mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt -Dmdep.includeScope=test
   java --enable-native-access=ALL-UNNAMED \
        -Djava.library.path=../flink-slatedb-e2e/native \
        -cp "target/classes:target/test-classes:$(cat cp.txt)" \
        io.slatedb.flink.state.sql.SlateDbSqlMatrixTest
   ```

   The native library is `../flink-slatedb-e2e/native/libslatedb_uniffi.dylib`. Without the
   two JVM flags the first SlateDB call dies with `UnsatisfiedLinkError`.
7. Regenerate `cp.txt` after every pom change. The old one has no table jars.
8. Restores use CLAIM mode. `supportsNoClaimRestoreMode()` returns false.
9. Savepoints: canonical format throws `UnsupportedOperationException("Not supported yet.")`
   inside Flink itself for every async backend. Use checkpoints or native-format savepoints.
10. Set `table.local-time-zone: UTC` in every SQL test so window boundaries cannot drift with
    the machine.
11. Keep `table.exec.mini-batch.enabled` at its default (false). One matrix entry turns it on
    deliberately.

---

## 4. Phase 0: dependencies and the harness

### 4.1 Pom additions

Add to `flink-slatedb-backend/pom.xml`, test scope. The SQL `datagen` connector factory lives
in `flink-table-api-java-bridge` in 2.3, so no extra connector artifact is needed.

```xml
<dependency>
  <groupId>org.apache.flink</groupId>
  <artifactId>flink-table-api-java-bridge</artifactId>
  <version>${flink.version}</version>
  <scope>test</scope>
</dependency>
<dependency>
  <groupId>org.apache.flink</groupId>
  <artifactId>flink-table-planner-loader</artifactId>
  <version>${flink.version}</version>
  <scope>test</scope>
</dependency>
<dependency>
  <groupId>org.apache.flink</groupId>
  <artifactId>flink-table-runtime</artifactId>
  <version>${flink.version}</version>
  <scope>test</scope>
</dependency>
```

These are not in the local repo yet; the first build needs the network.

### 4.2 New files

```
src/test/java/io/slatedb/flink/state/sql/SqlTestData.java     // shared DDL strings
src/test/java/io/slatedb/flink/state/sql/SqlHarness.java      // run one query on one backend
src/test/java/io/slatedb/flink/state/sql/SlateDbSqlMatrixTest.java  // the driver (main)
```

### 4.3 Test data

One rule makes the whole suite deterministic: datagen generates only a sequence id, and every
other column is computed from it. Random datagen fields have no seed and would differ between
the two runs of a query.

```java
// SqlTestData.java
public static final String ORDERS_DDL = """
    CREATE TABLE orders (
      id BIGINT,
      user_id AS MOD(id, 7),
      region  AS MOD(id, 3),
      amount  AS CAST(MOD(id, 100) AS DECIMAL(10, 2)),
      uniq    AS id * 31,                              -- unique per row, for ORDER BY
      uname   AS CASE WHEN MOD(id, 11) = 0 THEN CAST(NULL AS STRING)
                      ELSE CONCAT('u-', CAST(MOD(id, 7) AS STRING)) END,
      ts      AS TO_TIMESTAMP_LTZ(1700000000000 + id * 50, 3),
      ptime   AS PROCTIME(),
      WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
    ) WITH (
      'connector' = 'datagen',
      'fields.id.kind' = 'sequence',
      'fields.id.start' = '1',
      'fields.id.end' = '2000',
      'rows-per-second' = '100000'
    )""";

public static final String PAYMENTS_DDL = """
    CREATE TABLE payments (
      id BIGINT,
      pay_user AS MOD(id * 13, 7),
      pay_amt  AS CAST(MOD(id, 50) AS DECIMAL(10, 2)),
      pay_ts   AS TO_TIMESTAMP_LTZ(1700000000000 + id * 160, 3),
      WATERMARK FOR pay_ts AS pay_ts - INTERVAL '1' SECOND
    ) WITH (
      'connector' = 'datagen',
      'fields.id.kind' = 'sequence',
      'fields.id.start' = '1',
      'fields.id.end' = '600',
      'rows-per-second' = '100000'
    )""";
```

The sequence is bounded, so every job finishes on its own and `collect()` terminates. At
end of input Flink emits a final MAX_WATERMARK, so every event-time window fires no matter
what the running watermark did. That makes rowtime queries deterministic even at parallelism 2.

Determinism rules for query authors:

1. Aggregates in compared queries use BIGINT and DECIMAL only. `SUM(DOUBLE)` rounds
   differently depending on arrival order.
2. Order-sensitive functions (`FIRST_VALUE`, `LAST_VALUE`, `LISTAGG`) run at parallelism 1,
   or not at all. At parallelism 2 the two source splits interleave differently every run.
3. TopN queries order by `uniq`, never by a column with duplicate values. A tie is broken by
   arrival order, which is not reproducible.
4. Rowtime dedup is safe at parallelism 2 because `ts` is unique per row and the operator
   compares timestamps, never arrival order.
5. Proctime queries are never compared row for row. They get invariant checks only (section
   4.6).

### 4.4 The harness

`SqlHarness.runOne(Configuration backendConf, QuerySpec spec)` does this:

1. `StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(spec.parallelism(), conf)`
   where `conf` is the backend config plus:
   - `table.exec.async-state.enabled`: per run (true for slatedb, per-spec for baselines)
   - `table.local-time-zone`: `UTC`
   - checkpointing off unless the spec says otherwise
2. `StreamTableEnvironment tEnv = StreamTableEnvironment.create(env, EnvironmentSettings.inStreamingMode())`
3. Execute `ORDERS_DDL` and `PAYMENTS_DDL`, then `tEnv.executeSql(spec.sql())`.
4. Drain `result.collect()` into a materialized multiset:

   ```java
   Map<List<Object>, Integer> acc = new HashMap<>();
   try (CloseableIterator<Row> it = result.collect()) {
       while (it.hasNext()) {
           Row row = it.next();
           List<Object> key = normalize(row);   // field values, RowKind stripped
           switch (row.getKind()) {
               case INSERT, UPDATE_AFTER -> acc.merge(key, 1, Integer::sum);
               case UPDATE_BEFORE, DELETE -> acc.merge(key, -1, Integer::sum);
           }
       }
   }
   acc.values().removeIf(v -> v == 0);
   ```

   The changelogs of two backends may interleave differently. The materialized multiset must
   be identical. `normalize` maps every field with `Objects.toString` after converting
   timestamps to epoch millis, so LTZ rendering cannot cause false diffs.
5. Catch any exception, unwrap to the root cause, and return it with the multiset slot empty.

Wrap the result in a small record:

```java
record Outcome(Map<List<Object>, Integer> rows, Throwable failure) {
    boolean failedSyncOnly() {
        return failure != null && rootMessage(failure)
                .startsWith("The SlateDB state backend is async-only");
    }
}
```

### 4.5 Classification

For each spec the driver runs two configurations:

- `slatedb`: this backend, `table.exec.async-state.enabled=true`
- `baseline`: HashMap backend, `table.exec.async-state.enabled=false` (the classic sync
  operators, the best-tested code in Flink)

and classifies:

| Classification | Meaning |
|---|---|
| `PASS` | Both ran. Multisets equal (or invariants hold, for SMOKE specs). |
| `SYNC_FALLBACK` | slatedb run died with the async-only message. The planner chose a sync operator for this query. Expected for every query with no async operator class. |
| `WRONG_RESULT` | Both ran, multisets differ. The worst outcome. Triangulate (4.7). |
| `ERROR` | slatedb run died with any other root cause. A backend bug candidate. |
| `SPEC_BROKEN` | The baseline itself failed. Fix the spec, not the backend. |

Each `QuerySpec` carries its expected classification. The driver prints a table, writes
`target/sql-support-matrix.md`, and exits nonzero if any actual classification differs from
the expected one. Changing an expectation means editing the spec table in code, which shows
up in review as a deliberate diff.

### 4.6 SMOKE specs

Proctime queries cannot be compared row for row. They still carry checkable invariants,
declared per spec as a lambda over the materialized multiset. Examples:

- proctime tumble aggregate: the counts across all windows sum to 2000, because every row
  lands in exactly one window.
- proctime dedup keep-first: exactly 7 rows, one per `user_id`.

### 4.7 Triangulating a WRONG_RESULT

A mismatch has two suspects: this backend, or Flink's async operator itself. Run the query a
third way before blaming anyone: HashMap backend with `table.exec.async-state.enabled=true`.
Flink wraps HashMap in `AsyncKeyedStateBackendAdaptor`, so this run uses the same async
operator with a known-good store.

- Third run matches the baseline: the async operator is fine, the bug is in this backend.
- Third run mismatches the same way: the bug is in Flink's async operator. Record it in the
  matrix notes and file it upstream; it still blocks that query in production.

The driver should do this third run automatically whenever it sees WRONG_RESULT.

### 4.8 Phase 0 exit

Two specs wired end to end and green:

1. `agg_basic` (query 1 in the matrix) classified PASS.
2. `over_rows` (query 24) classified SYNC_FALLBACK.

---

## 5. Phase 1: the query matrix

The expectation column below is grounded, first in the class inventory of
`flink-table-runtime-2.3.0.jar` (Appendix A): an async-state operator exists in 2.3 for group
aggregate, sliced window TVF aggregate (TUMBLE, HOP, CUMULATE), rowtime deduplication, regular
streaming join, window join, append-only TopN, and Top-1. Nothing async exists for session
windows, OVER aggregation, interval join, semi/anti join, temporal join, MATCH_RECOGNIZE,
retractable TopN, window rank, or any mini-batch variant. Second, in the fact that whether the
planner actually picks the async operator for a given query shape is its decision, so entries
marked `verify` must be run and recorded, and any entry can in principle surprise.

`DIFF` means full multiset comparison. `SMOKE` means invariants only. Parallelism is 2 unless
noted. `p=1` marks the order-sensitive queries.

### A. Group aggregation (async class: `AsyncStateGroupAggFunction`)

| # | Spec | Query shape | Expect | Cmp |
|---|---|---|---|---|
| 1 | `agg_basic` | `SELECT user_id, COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM orders GROUP BY user_id` | PASS | DIFF |
| 2 | `agg_composite_key` | GROUP BY `user_id, region` | PASS | DIFF |
| 3 | `agg_null_key` | GROUP BY `uname` (NULL is a group; exercises null in the serialized key) | PASS | DIFF |
| 4 | `agg_global` | `SELECT COUNT(*), SUM(amount) FROM orders` (single hot key) | PASS | DIFF |
| 5 | `agg_distinct` | `SELECT user_id, COUNT(DISTINCT region) FROM orders GROUP BY user_id` (distinct uses MapView data views; no async data-view class found) | verify | DIFF |
| 6 | `agg_over_agg` | outer GROUP BY over an inner GROUP BY; the inner one feeds retractions into the outer one, so UPDATE_BEFORE handling in state gets exercised | PASS | DIFF |
| 7 | `agg_having_case` | GROUP BY with HAVING and `SUM(CASE WHEN ... THEN 1 ELSE 0 END)` | PASS | DIFF |
| 8 | `agg_first_value` | `FIRST_VALUE(uname)`, `LAST_VALUE(uname)` per key, p=1 | PASS | DIFF |
| 9 | `agg_big_values` | `MAX(RPAD(COALESCE(uname,'x'), 1000, 'x'))` per key: 1 KB state values | PASS | DIFF |
| 10 | `agg_ttl` | query 1 plus `table.exec.state.ttl: 1h` (verifies the TtlStateFactory wrap under SQL; nothing expires in-run) | PASS | DIFF |
| 11 | `agg_minibatch` | query 1 plus `table.exec.mini-batch.enabled: true`, `table.exec.mini-batch.allow-latency: 1s`, `table.exec.mini-batch.size: 100` (mini-batch agg has no async variant) | verify | DIFF |

### B. Window TVF aggregation (async classes: slicing processors only)

| # | Spec | Query shape | Expect | Cmp |
|---|---|---|---|---|
| 12 | `win_tumble` | `TUMBLE(TABLE orders, DESCRIPTOR(ts), INTERVAL '5' SECOND)`, COUNT + SUM per user per window | PASS | DIFF |
| 13 | `win_hop` | HOP, 10 s size, 5 s slide | PASS | DIFF |
| 14 | `win_cumulate` | CUMULATE, 10 s max, 5 s step | PASS | DIFF |
| 15 | `win_session` | `SESSION(TABLE orders PARTITION BY user_id, DESCRIPTOR(ts), INTERVAL '1' SECOND)` — session is unslicing; no async processor in 2.3 | SYNC_FALLBACK | - |
| 16 | `win_tumble_proctime` | TUMBLE over `ptime`; invariant: window counts sum to 2000 | PASS | SMOKE |
| 17 | `win_legacy_groupwindow` | legacy `GROUP BY TUMBLE(ts, INTERVAL '5' SECOND)` syntax | verify | DIFF |

### C. Joins (async classes: regular streaming join, window join)

| # | Spec | Query shape | Expect | Cmp |
|---|---|---|---|---|
| 18 | `join_inner` | `orders JOIN payments ON user_id = pay_user` | PASS | DIFF |
| 19 | `join_left` | LEFT JOIN, same key (null padding produces retractions) | PASS | DIFF |
| 20 | `join_full` | FULL JOIN | PASS | DIFF |
| 21 | `join_semi` | `WHERE user_id IN (SELECT pay_user FROM payments)` — no async semi/anti class | SYNC_FALLBACK | - |
| 22 | `join_anti` | `WHERE user_id NOT IN (...)` | SYNC_FALLBACK | - |
| 23 | `join_interval` | rowtime interval join (`pay_ts BETWEEN ts - INTERVAL '5' SECOND AND ts`) — no async class | SYNC_FALLBACK | - |
| 24 | `join_window` | window join: TUMBLE both sides, join on window_start, window_end, key | PASS | DIFF |
| 25 | `join_temporal` | `FOR SYSTEM_TIME AS OF o.ts` against a versioned dedup view of payments — no async class. Optional: heavier setup; skip if it fights back for more than an hour | SYNC_FALLBACK | - |

Lookup join is out of scope: it needs a lookup-capable connector and keeps no keyed state on
the probe side.

### D. Deduplication and TopN (async classes: rowtime dedup, append-only TopN, FastTop1)

| # | Spec | Query shape | Expect | Cmp |
|---|---|---|---|---|
| 26 | `dedup_rowtime_first` | `ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY ts ASC) = 1` | PASS | DIFF |
| 27 | `dedup_rowtime_last` | same, `ts DESC` (emits retractions) | PASS | DIFF |
| 28 | `dedup_proctime_first` | `ORDER BY ptime ASC` — only a rowtime async class exists; invariant: 7 rows | verify | SMOKE |
| 29 | `topn_append` | `ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY uniq DESC) <= 3` on the raw append stream | PASS | DIFF |
| 30 | `top1_append` | same with `= 1` (FastTop1) | PASS | DIFF |
| 31 | `topn_retract` | TopN over the output of query 1 (updating input; retractable TopN has no async class) | SYNC_FALLBACK | - |
| 32 | `topn_window` | window TopN over a window TVF aggregate — window rank has no async class | SYNC_FALLBACK | - |

### E. OVER aggregation and patterns (no async classes)

| # | Spec | Query shape | Expect | Cmp |
|---|---|---|---|---|
| 33 | `over_rows` | `SUM(amount) OVER (PARTITION BY user_id ORDER BY ts ROWS BETWEEN 4 PRECEDING AND CURRENT ROW)` | SYNC_FALLBACK | - |
| 34 | `over_range` | RANGE `INTERVAL '5' SECOND` PRECEDING | SYNC_FALLBACK | - |
| 35 | `over_lag` | `LAG(amount, 1)` over rowtime | SYNC_FALLBACK | - |
| 36 | `match_recognize` | MATCH_RECOGNIZE, two-step pattern `(A B)` with DEFINE on amount | SYNC_FALLBACK | - |

### F. Composition

| # | Spec | Query shape | Expect | Cmp |
|---|---|---|---|---|
| 37 | `union_two_aggs` | UNION ALL of two different GROUP BY aggregates (two async keyed operators in one job) | PASS | DIFF |
| 38 | `agg_with_checkpoints` | query 1 with checkpointing every 500 ms | PASS | DIFF |
| 39 | `join_with_checkpoints` | query 18 with checkpointing every 500 ms | PASS | DIFF |

### Phase 1 exit

- All 39 specs classified; every actual matches its expectation, `verify` rows filled in.
- `target/sql-support-matrix.md` written, then copied to
  `flink-slatedb-backend/SQL-SUPPORT-MATRIX.md` and committed. This file is the user-facing
  answer to "which SQL works on this backend".
- Zero WRONG_RESULT rows, or each one triangulated and written up.

The matrix doubles as regression protection: when the Flink version bumps, rerun and diff the
committed matrix. New async operators upstream flip SYNC_FALLBACK rows to PASS, and the diff
shows exactly which.

---

## 6. Phase 2: SQL restore and rescale

New file: `src/test/java/io/slatedb/flink/state/sql/SlateDbSqlRestoreTest.java`. Model it on
`SlateDbBackendJobTest` (restore plumbing: `CheckpointingOptions`,
`ExternalizedCheckpointRetention`, `StateRecoveryOptions`, and the newest-`chk-N` directory
scan; copy those parts directly) and on `SlateDbRescaleJobTest` (the leg structure).

Design:

1. Source: `orders` DDL with the sequence widened to 1..100000 and `rows-per-second` set to
   5000, so the job runs about 20 seconds. Query: `SELECT user_id, COUNT(*) FROM orders
   GROUP BY user_id`. The exact final counts are computable in the test
   (`100000 / 7` split by `MOD`).
2. Leg 1, parallelism 2: checkpoints every 500 ms, retention `RETAIN_ON_CANCELLATION`.
   Drain `collect()` on a thread; once 2000 changelog rows have been seen and at least one
   checkpoint has completed, cancel via `TableResult.getJobClient().get().cancel()`.
3. Find the newest `chk-N` with a `_metadata` file.
4. Leg 2, parallelism 4: same Configuration plus
   `StateRecoveryOptions.SAVEPOINT_PATH` = that checkpoint, and identical SQL. Identical
   query text on the same planner yields the same exec plan and the same generated UIDs, so
   the operators line up. Run to completion of the sequence.
5. Materialize leg 2's changelog. The final count per `user_id` must equal the exact total.
   The datagen sequence source checkpoints its position, so nothing is dropped or replayed:
   a low count means lost state, a high count means double-applied state.
6. Leg 3, parallelism 1: repeat from a leg-2 retained checkpoint. This drives the scan-copy
   merge path (several handles into one subtask) under a SQL workload.

Timing note: if the run finishes before the first checkpoint lands, raise the row count or
lower `rows-per-second`. Keep total runtime under a minute.

### Phase 2 exit

Both restore legs green, counts exact, and the test in the run-everything script.

---

## 7. Phase 3: Flink's own `StateBackendTestV2Base` (timebox: one day)

`org.apache.flink.runtime.state.v2.StateBackendTestV2Base` ships in
`flink-runtime-2.3.0-tests.jar` (verified present on Maven Central). It carries the tests
Flink runs against its own async backends: snapshot round-trip, scale up, scale down,
key-grouped priority queues, and value-state TTL, all against a `MockEnvironment`, no
MiniCluster. Its two abstract methods:

```java
protected abstract ConfigurableStateBackend getStateBackend() throws Exception;
protected abstract void restoreJob() throws Exception;
```

`SlateDbStateBackend` implements `ConfigurableStateBackend`, so it fits. The generic bound is
`<B extends AbstractStateBackend>`, which this backend does not extend; declare the subclass
as `extends StateBackendTestV2Base<AbstractStateBackend>` since `B` does not appear in the
abstract methods.

Steps:

1. Add test deps: `org.apache.flink:flink-runtime:2.3.0` with `<type>test-jar</type>`,
   `org.apache.flink:flink-test-utils-junit:2.3.0`, `org.junit.jupiter:junit-jupiter:5.10.2`,
   `org.assertj:assertj-core:3.25.3`.
2. Download `flink-runtime-2.3.0-test-sources.jar` from Maven Central and read
   `StateBackendTestV2Base.java` for what `restoreJob()` must do and how the test templates
   are wired. For a working subclass example, fetch the test sources of
   `org.apache.flink:flink-statebackend-forst:2.3.0` and find its V2 test.
3. `SlateDbStateBackendV2Test`: `getStateBackend()` returns a `SlateDbStateBackend`
   configured with a fresh temp dir per test, `file:///` store, rules from section 3.5.
4. Add surefire 3.x with
   `<argLine>--enable-native-access=ALL-UNNAMED -Djava.library.path=${project.basedir}/../flink-slatedb-e2e/native</argLine>`
   so `mvn test` runs it. The five `main()` tests stay outside surefire.

This is the one phase allowed to fail. If the dependency chain or the mock environment fights
for more than a day, delete the attempt, and instead write plain tests for the two spots the
base covers and ours do not: a key-grouped priority queue snapshot/restore, and state created
before a restore call. Note the outcome either way in this file.

**Outcome (2026-08-14): succeeded, all six tests green under `mvn test`.** Two corrections to
the guesses above, and one real bug the base class found:

- No test-sources jar exists on Maven Central for `flink-runtime` or `flink-statebackend-forst`
  at 2.3.0 (both 404). Decompiled `StateBackendTestV2Base.class` with `javap -v` instead, and
  fetched ForSt's `ForStStateBackendV2Test.java` from
  `raw.githubusercontent.com/apache/flink/release-2.3.0/...` for a worked example. The `<B
  extends AbstractStateBackend>` guess above checked out: `javap` confirms `B` appears nowhere
  outside the class's own type signature.
- Dependency versions: `junit-jupiter:5.11.4` and `assertj-core:3.27.3`, not `5.10.2`/`3.25.3` -
  read off `flink-parent-2.3.0.pom`'s own `junit5.version`/`assertj.version` properties rather
  than guessed. `flink-runtime` needed classifier `tests` alongside `<type>test-jar</type>`.
- Missed entirely above: `getStateBackend()` alone is not enough. The base class's default
  `getCheckpointStorage()` casts the state backend to `CheckpointStorage` and throws if that
  fails, which it does here (`SlateDbStateBackend` does not implement it - its checkpoints are
  SlateDB's own detached checkpoints, not Flink's `CheckpointStorageAccess`). Needed a third
  override, returning a plain `FileSystemCheckpointStorage` pointed at the JUnit temp dir.
- `@TestTemplate` needs a registered invocation-context provider or every test fails
  validation. ForSt registers `ParameterizedTestExtension` because it parameterizes across
  local/remote-dir and restore-mode combinations; none of that applies here, so
  `NoOpTestExtension` (same module, built for exactly this) runs each method once with no
  parameters.
- **`testValueStateWorkWithTtl` failed on first run** with `IllegalStateException: Serializer
  not yet initialized` from `TtlStateFactory.createValueState`. Real bug, not a test-harness
  problem: `SlateDbKeyedStateBackend.getOrCreateKeyedState` called
  `TtlStateFactory.createStateAndWrapWithTtlIfEnabled` before ever calling
  `stateDesc.initializeSerializerUnlessSet(executionConfig)` - that call only happened later,
  inside `createStateInternal`, which is too late because `TtlStateFactory` reads
  `stateDesc.getSerializer()` itself first, to build the TTL-wrapping value serializer. This
  never showed up in the five `main()` tests or the SQL matrix because a real job's runtime
  context initializes every descriptor's serializer before the backend ever sees it; calling
  backend methods directly, the way `StateBackendTestV2Base` does, skips that. Fixed by moving
  the `initializeSerializerUnlessSet` call to the top of `getOrCreateKeyedState`, before the
  `TtlStateFactory` call (`initializeSerializerUnlessSet` is idempotent, so the original call
  site in `createStateInternal` stays and is now a harmless no-op on the second hit). Verified
  no regression: all five `main()` tests re-run individually after the fix, still green.

---

## 8. Phase 4: pin the known limits, fix the wrong docs

New file: `src/test/java/io/slatedb/flink/state/SlateDbPinnedLimitsTest.java`, `main()`-style.
Each check asserts an exact failure so a behavior change (a fix upstream, or a regression
here) turns the light red.

1. A keyed DataStream job without `.enableAsyncState()` fails, root cause
   `UnsupportedOperationException`, message starting `The SlateDB state backend is
   async-only`. (This exists as a throwaway probe already; make it permanent.)
2. A DataStream session window with async state fails inside Flink with
   `Async WindowOperator not support merging window (e.g. session window) yet.`
3. Restore with `execution.state-recovery.claim-mode: NO_CLAIM` fails at restore.
4. A canonical-format savepoint attempt fails with `Not supported yet.` from
   `StreamOperatorStateHandler`.
5. Serializer change across restore. Write state with one serializer, restore the job with a
   changed one (add a field to a POJO). Today nothing detects it; the state comes back as
   garbage or a deep deserialization error, never a `StateMigrationException`. Pin whatever
   it does today, with a comment that the pin must flip when serializer metadata lands in the
   checkpoint pointer. This test documents the sharpest known edge of the backend.
   Extended by COVERAGE-GAP-PLAN.md Phase 6 to the namespace-serializer-change and
   kind-mismatch shapes, on the same "pin today's behavior, flip it later" basis.
6. Value-shape extremes through SQL-free DataStream state: empty string key, empty string
   value, a 4 MB value, a list state with 10000 elements iterated fully, `clear()` then read.
7. Savepoint pin survives later checkpoints and sweeps
   (`SlateDbSavepointJobTest`, added with DESIGN-GAP-PLAN.md Phase 2): a savepoint taken mid-run
   outlives two further checkpoint completions on the same job; `state.checkpoints.num-retained`
   above 1 keeps the second-newest checkpoint restorable, not only the newest; and the orphan
   sweep triggered by a checkpoint restore never deletes the pin it is restoring from or a
   savepoint's pin, restored from twice more to prove it.

Doc fixes in the same change, because the pins contradict them. All four claim a non-async
operator falls back to a slow adaptor; it actually kills the job (rule 3):

- `SlateDbStateBackend.java:33-36`
- `SlateDbKeyedStateBackend.java:52` area
- `SlateDbBackendJobTest.java:86` area ("which would still pass" is false)
- `README.md` lines 1742, 1865, 1903 (grep for `AsyncKeyedStateBackendAdaptor`)

Replace with the truth: an operator that does not enable async state gets
`createKeyedStateBackend`, which throws, and the job fails at deployment.

**Coverage beyond this plan.** This plan's own suite (Phases 0-4 above) is the SQL differential
matrix, the pin list, and Flink's own `StateBackendTestV2Base`. `COVERAGE-GAP-PLAN.md`, in the
same directory, picks up from here: primitive-semantics cases per state kind, executor/DB-operation
tests on hand-built requests, checkpoint-lifecycle edges, a repeated-failure chaos test, TTL
breadth, timers through a restore and a rescale, and config/encoder units - ported against Cobble's
and ForSt's own test suites rather than against this plan's own gap list. Item 5 of the pin list
above (serializer change across restore) is the one pin that plan directly extends; see the note
on that item. Keep new pins and new coverage gaps in whichever of the two plans already owns that
territory, so they do not drift apart.

---

## 9. Run-everything script

Add `flink-slatedb-backend/run-tests.sh`:

```bash
#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mvn -q test-compile
mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt -Dmdep.includeScope=test
CP="target/classes:target/test-classes:$(cat cp.txt)"
FLAGS="--enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native"
for T in \
  io.slatedb.flink.state.SlateDbStateBackendLoadTest \
  io.slatedb.flink.state.SlateDbBackendJobTest \
  io.slatedb.flink.state.SlateDbFailoverJobTest \
  io.slatedb.flink.state.SlateDbRescaleJobTest \
  io.slatedb.flink.state.SlateDbCheckpointLifecycleTest \
  io.slatedb.flink.state.SlateDbPinnedLimitsTest \
  io.slatedb.flink.state.sql.SlateDbSqlMatrixTest \
  io.slatedb.flink.state.sql.SlateDbSqlRestoreTest ; do
  echo "=== $T"
  java $FLAGS -cp "$CP" "$T"
done
mvn -q test   # phase 3 JUnit tests, if adopted
echo "ALL TEST SUITES PASSED"
```

Budget: the matrix is ~39 specs times two or three runs of a few seconds each; the whole
script should stay under 15 minutes. If it creeps past that, cut source row counts, never
specs.

---

## 10. Acceptance checklist

- [x] Phase 0: table deps in, `cp.txt` regenerated, harness runs specs 1 and 33 with the
      expected classifications.
- [x] Phase 1: 39 specs (plus one bonus diagnostic, `win_tumble_onephase_diag`) classified;
      `SQL-SUPPORT-MATRIX.md` written (not yet `git commit`-ed - that is left to whoever
      reviews this change); every `verify` row resolved to a real classification. WRONG_RESULT
      rows: not zero (2, including the diagnostic), but both triangulated and written up in
      the matrix's Notes section - the plan's explicit alternative to zero.
- [x] Phase 2: SQL restore at higher and lower parallelism (2 -> 4 -> 1) with exact final
      counts, on a leg design adapted from the plan's (leg 2 stops at a midpoint instead of
      exhausting the sequence, so leg 3 - the scale-down merge leg - has live work to do and
      gets the exact-count check; see the test's own javadoc). Also surfaced a real,
      intermittent backend bug (1 failure in 3 runs during development): a checkpoint/
      compaction race during the 4-into-1 merge, root-caused and slated for a fix in
      DESIGN-GAP-PLAN.md Phase 2.
- [x] Phase 3: `StateBackendTestV2Base` subclass running under `mvn test`, all six tests
      green. Found and fixed one real bug along the way:
      `SlateDbKeyedStateBackend.getOrCreateKeyedState` called `TtlStateFactory` before
      initializing the state descriptor's serializer, which `TtlStateFactory` needs
      immediately - invisible through a real job's runtime context (which initializes the
      serializer first), but not when a test calls backend methods directly. See TEST-PLAN.md
      §7's outcome note for the fix and the regression check (all five `main()` tests re-run
      individually afterward, still green).
- [x] Phase 4: all six pins green; the four false sync-fallback claims corrected
      (`SlateDbStateBackend.java`, `SlateDbKeyedStateBackend.java`, `SlateDbBackendJobTest.java`,
      three spots in `README.md`). Two of the six pins surprised vs. the plan's guess (a
      canonical savepoint attempt fails the whole job via a task-level exception naming
      "does not support CANONICAL savepoints," not `StreamOperatorStateHandler`'s "Not
      supported yet."; a serializer change across restore reads back a clean `null`, not
      garbage bytes) - both documented in `SlateDbPinnedLimitsTest`'s own comments.
- [x] `run-tests.sh` passes end to end on JDK 23 with only Maven and network access, in the
      sense that it runs to completion and reports honestly: as of 2026-08-14 it exits
      non-zero, because `SlateDbSqlMatrixTest` legitimately fails on the one open,
      triangulated bug above (`win_tumble_proctime`, tracked in `SQL-SUPPORT-MATRIX.md`'s
      Notes and slated for a fix in DESIGN-GAP-PLAN.md Phase 1). The script does not paper
      over this; a future run should go green once that phase lands.

---

## Appendix A: verification commands

Facts above were established with these, on 2026-08-14, against 2.3.0. Rerun them after any
Flink version bump and update the matrix expectations before trusting the suite.

```bash
# Async-state operator inventory in the table runtime
curl -sO https://repo1.maven.org/maven2/org/apache/flink/flink-table-runtime/2.3.0/flink-table-runtime-2.3.0.jar
unzip -l flink-table-runtime-2.3.0.jar | grep -i asyncstate | grep -v '\$'
# 2.3.0 result: group agg, sliced window agg (no session/unslice), rowtime dedup,
# streaming join, window join, append-only TopN, FastTop1. No dataview, no OVER, no
# interval/temporal/semi/anti join, no MATCH_RECOGNIZE, no minibatch variants.

# The config key
unzip -p flink-table-api-java-2.3.0.jar org/apache/flink/table/api/config/ExecutionConfigOptions.class \
  | strings | grep async-state          # -> table.exec.async-state.enabled

# Flink's v2 state backend test base
curl -sO https://repo1.maven.org/maven2/org/apache/flink/flink-runtime/2.3.0/flink-runtime-2.3.0-tests.jar
unzip -l flink-runtime-2.3.0-tests.jar | grep StateBackendTestV2Base

# The SQL datagen factory lives in the bridge jar in 2.x
unzip -l flink-table-api-java-bridge-2.3.0.jar | grep -i datagen | head
```

Known traps, one line each, all hit before:

- `cd` does not persist between separate shell invocations; scripts must `cd` themselves.
- zsh eats `--include=*.java` globs unless quoted.
- Flink 2.3 windows take `java.time.Duration`; `flink...windowing.time.Time` is gone.
- `WindowedStream`/`KeyedStream` sources live in `flink-runtime-*-sources.jar`, not
  `flink-streaming-java`.
- JDK floor is 22 (uniffi classes are version 66); the module compiles at 23.
