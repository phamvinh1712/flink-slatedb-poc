package io.slatedb.flink.state.sql;

import org.apache.flink.configuration.Configuration;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.slatedb.flink.state.sql.SqlHarness.Classification.KNOWN_ISSUE;
import static io.slatedb.flink.state.sql.SqlHarness.Classification.PASS;
import static io.slatedb.flink.state.sql.SqlHarness.Classification.SYNC_FALLBACK;
import static io.slatedb.flink.state.sql.SqlHarness.Classification.WRONG_RESULT;
import static io.slatedb.flink.state.sql.SqlHarness.QuerySpec;

/**
 * Differential SQL suite: runs each spec on SlateDB and on HashMap, compares, and records which SQL
 * operators run at all on this backend (TEST-PLAN.md §4, §5).
 *
 * <p>Needs JDK 22+ and the SlateDB native library on {@code java.library.path}; see the run command in
 * TEST-PLAN.md §3 rule 6. Pass one or more spec names as program args to run a subset while iterating;
 * a filtered run skips writing {@code target/sql-support-matrix.md} so it cannot clobber a full one.
 */
public class SlateDbSqlMatrixTest {

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: SQL support matrix ===");
        System.out.println("Runtime Java: " + System.getProperty("java.version"));

        File root = Files.createTempDirectory("slatedb-sql").toFile();
        Configuration slatedbConf = SqlHarness.slatedbConf(root);
        System.out.println("SlateDB state: " + root);

        List<QuerySpec> specs = Specs.all();
        boolean filtered = args.length > 0;
        if (filtered) {
            // Each arg may itself be a comma-separated list, so both `a,b` (one shell word) and `a b`
            // (two shell words) work as a filter.
            Set<String> wanted = new java.util.HashSet<>();
            for (String arg : args) {
                for (String name : arg.split(",")) {
                    if (!name.isBlank()) {
                        wanted.add(name.trim());
                    }
                }
            }
            specs = specs.stream().filter(s -> wanted.contains(s.name)).toList();
            System.out.println("Filtered to: " + specs.stream().map(s -> s.name).toList());
        }
        // Two subtasks interleave a request trace on one log; a diagnostic run wants one. Does not touch
        // a spec's own permanent parallelism, so the matrix itself never sees this (WINDOW-AGG-FIX-PLAN.md).
        String parallelismOverride = System.getenv("SQL_MATRIX_PARALLELISM");
        if (parallelismOverride != null) {
            int p = Integer.parseInt(parallelismOverride);
            specs = specs.stream().map(s -> s.withParallelism(p)).toList();
            System.out.println("Parallelism overridden to " + p + " for this run");
        }
        List<SqlHarness.Result> results = new ArrayList<>();
        boolean ok = true;

        try {
            for (QuerySpec spec : specs) {
                long start = System.nanoTime();
                SqlHarness.Result r = SqlHarness.classify(spec, slatedbConf);
                results.add(r);
                double secs = (System.nanoTime() - start) / 1e9;
                boolean rowOk = r.ok();
                ok &= rowOk;
                String status = r.isVerify() ? "VERIFY" : (rowOk ? "PASS" : "FAIL");
                System.out.printf(
                        "  [%s] %-28s expect=%-14s actual=%-14s (%.1fs)%s%n",
                        status,
                        spec.name,
                        r.isVerify() ? "?" : spec.expect,
                        r.actual(),
                        secs,
                        r.detail().isEmpty() ? "" : " - " + r.detail());
            }
        } finally {
            // Kept around on request so SlateDbWindowStateDump (WINDOW-AGG-FIX-PLAN.md step 3) has
            // something to open after this process exits.
            if (System.getenv("SQL_MATRIX_KEEP_STATE") == null) {
                SlateDbSqlMatrixTest.deleteRecursively(root);
            } else {
                System.out.println("SQL_MATRIX_KEEP_STATE set - leaving " + root + " on disk");
            }
        }

        if (filtered) {
            System.out.println("(filtered run - not writing sql-support-matrix.md)");
        } else {
            writeMatrix(results);
        }

        long wrongResults =
                results.stream().filter(r -> r.actual() == SqlHarness.Classification.WRONG_RESULT).count();
        long verifyRows = results.stream().filter(SqlHarness.Result::isVerify).count();
        System.out.println();
        System.out.println("WRONG_RESULT rows: " + wrongResults);
        System.out.println("verify rows (no expectation pinned yet): " + verifyRows);
        System.out.println(ok ? "RESULT: PASS - every spec classified as expected" : "RESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    private static void writeMatrix(List<SqlHarness.Result> results) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append("# SQL support matrix\n\n");
        sb.append("Generated by `SlateDbSqlMatrixTest`. See `flink-slatedb-backend/TEST-PLAN.md` §5 for how ")
                .append("each expectation was derived.\n\n");
        sb.append("| # | Spec | Expect | Actual | Match | Detail |\n");
        sb.append("|---|---|---|---|---|---|\n");
        int i = 1;
        for (SqlHarness.Result r : results) {
            sb.append("| ")
                    .append(i++)
                    .append(" | `")
                    .append(r.spec().name)
                    .append("` | ")
                    .append(r.isVerify() ? "verify" : r.spec().expect)
                    .append(" | ")
                    .append(r.actual())
                    .append(" | ")
                    .append(r.isVerify() ? "n/a" : (r.ok() ? "yes" : "**NO**"))
                    .append(" | ")
                    .append(r.detail().replace("|", "\\|"))
                    .append(" |\n");
        }
        sb.append("\n## Notes\n\n");
        sb.append(
                "- **`win_tumble`/`win_hop`/`win_cumulate` surprised** (§5 preamble: \"any entry can in "
                        + "principle surprise\"). The plan expected PASS because "
                        + "`flink-table-runtime-2.3.0.jar` ships `AsyncStateWindowAggOperator`. Empirically, "
                        + "Flink's default `table.optimizer.agg-phase-strategy=AUTO` chooses two-phase "
                        + "local-global aggregation for this low-cardinality GROUP BY key, and the *global* "
                        + "phase of that plan does not route through the async operator - it still calls "
                        + "`createKeyedStateBackend`, which throws. Real answer: SYNC_FALLBACK.\n");
        sb.append(
                "- **`win_tumble_onephase_diag`** (not one of the plan's original 39, promoted from "
                        + "diagnostic to a permanent pinned row by WINDOW-AGG-FIX-PLAN.md): forcing "
                        + "`table.optimizer.agg-phase-strategy=ONE_PHASE` routes the same query through "
                        + "`AsyncStateWindowAggOperator`. It runs and produces a **WRONG_RESULT**. A request "
                        + "trace (`-Dslatedb.trace.state-requests=true`) shows every request this backend "
                        + "serves is correctly namespaced and uncontended - no null namespace, no "
                        + "same-container conflict, no get/update pair that disagrees with itself. "
                        + "`SlateDbWindowStateDump` shows why anyway: one leftover accumulator entry after a "
                        + "clean run, the same key group and window every time across four runs. It is the "
                        + "chronologically last window in the whole run, opened only by one key's data, that "
                        + "no other key's data ever reaches. The mechanism traces into "
                        + "`flink-table-runtime`'s `AsyncStateAggCombiner#asyncCombine`: it skips "
                        + "registering that window's firing timer whenever "
                        + "`isWindowFired(window, currentWatermark, ...)` is already true, on the "
                        + "assumption something else already fired it. For this window, nothing else does - "
                        + "its only data arrives in the very flush the terminal watermark itself triggers, "
                        + "after that watermark's own timer sweep has already run. The bug is real and it is "
                        + "upstream: this backend's own request handling is clean by the trace's own "
                        + "evidence. HashMap+async does not reproduce it in the same run; this pass traced "
                        + "the mechanism but not why the backend changes whether the race resolves the same "
                        + "way.\n");
        sb.append(
                "- **`win_tumble_proctime` stays WRONG_RESULT - root cause found, and it is not a "
                        + "defect.** COVERAGE-FOLLOWUP-PLAN.md Phase 3 traced it through three pieces of "
                        + "`flink-table-runtime`, each working exactly as documented. "
                        + "`SliceAssigners.AbstractSliceAssigner#assignSliceEnd` assigns a proctime record's "
                        + "window slice from `clock.currentProcessingTime()` - whatever wall-clock instant "
                        + "this operator happens to handle the record, not any timestamp captured earlier. "
                        + "`AbstractAsyncStateSliceWindowAggProcessor#processElement` registers that slice's "
                        + "firing timer immediately, every record, unconditionally - but only buffers the "
                        + "record; nothing reaches async state yet. The buffer flushes only when a later "
                        + "record's arrival pushes `advanceProgress` past its next trigger point, so "
                        + "flushing is paced by record arrival. The firing timer is paced by the wall clock "
                        + "instead, through Flink's own timer service, whether or not any record has arrived "
                        + "at all. `AsyncStateSliceUnsharedWindowAggProcessor#fireWindow` reads committed "
                        + "state straight from the backend when that timer fires, and a tumbling window "
                        + "never fires twice - so whatever is still sitting in the buffer at that instant is "
                        + "gone once it flushes later, and whatever record hasn't reached this operator yet "
                        + "gets stamped into whichever slice is current when it finally does, not the one it "
                        + "would have gotten if the pipeline weren't behind. Two clocks, one paced by data, "
                        + "one by wall time, same window - and Flink's own docs already call processing time "
                        + "\"dependent on the speed of the record's transmission through the system,\" not "
                        + "deterministic under backpressure. SlateDB does not introduce a new failure mode "
                        + "here. Its async/FFI round trip is just slow enough, next to HashMap's, to turn a "
                        + "rare race into a near-certain one. Measured: 20 runs of this spec on HashMap+async "
                        + "alone hit the invariant violation 4 times (20%); 3 of those 4 keep the full row "
                        + "count (bunching only - the benign half of plan hypothesis H4) and 1 is a genuine "
                        + "loss. 20 runs against real SlateDB - 10 at `max-in-flight-reads=1`, 10 at the "
                        + "default 256, testing a latency-amplification theory since `SlateDbOptions` has no "
                        + "block-cache-size knob to turn - hit it 20 for 20, every one a real loss (the "
                        + "row-count sum never once reached 2000) with windows collapsed to 2 of the expected "
                        + "8 every time, worse than any HashMap+async failure, and no different between the "
                        + "two concurrency settings. That last part has its own explanation: this query's "
                        + "GROUP BY is `window_start, window_end` only, no data key, and Flink's own "
                        + "`KeyAccountingUnit` already serializes every async op under one key regardless of "
                        + "backend - with no data key, that holds globally here, so `max-in-flight-reads` "
                        + "never had concurrent different-key traffic to parallelize to begin with. "
                        + "KNOWN_ISSUE is this row's permanent classification, not a placeholder for a "
                        + "future fix. There is nothing here to fix.\n");
        sb.append(
                "- **`dedup_rowtime_first`/`dedup_proctime_first` surprised.** The plan predicted PASS for "
                        + "`dedup_rowtime_first` from the class inventory (\"rowtime dedup\" listed as "
                        + "async-capable). Empirically only keep-LAST (`dedup_rowtime_last`, #28) reaches an "
                        + "async class; keep-FIRST (once a key's first row is seen, no future write is ever "
                        + "needed) has no async processor wired up in 2.3 and falls to SYNC_FALLBACK "
                        + "regardless of time attribute.\n");
        File out = new File("target/sql-support-matrix.md");
        out.getParentFile().mkdirs();
        Files.writeString(out.toPath(), sb.toString());
        System.out.println("Matrix written to " + out.getAbsolutePath());
    }

    static void deleteRecursively(File dir) {
        File[] children = dir.listFiles();
        if (children != null) {
            for (File child : children) {
                deleteRecursively(child);
            }
        }
        dir.delete();
    }

    /** The 39-query matrix (TEST-PLAN.md §5, groups A-F). Numbers in comments match the plan's table. */
    private static final class Specs {

        // ---- invariant helpers for SMOKE specs (proctime queries, never compared row-for-row) ----

        /** Sum of a BIGINT count column (weighted by row multiplicity) across the whole multiset. */
        private static long countColumnSum(Map<List<Object>, Integer> rows, int countColumnIndex) {
            long total = 0;
            for (Map.Entry<List<Object>, Integer> e : rows.entrySet()) {
                total += Long.parseLong((String) e.getKey().get(countColumnIndex)) * e.getValue();
            }
            return total;
        }

        private static boolean countColumnSumInRange(
                Map<List<Object>, Integer> rows, int countColumnIndex, long min, long max) {
            long total = countColumnSum(rows, countColumnIndex);
            return total >= min && total <= max;
        }

        /**
         * No single window's count is more than {@code maxPerWindow}. Catches windows silently coalesced
         * together (several boundaries' worth of rows folded into one bucket) rather than firing on their
         * own - a sum-only check can pass even when several window boundaries went missing this way.
         */
        private static boolean noWindowExceeds(
                Map<List<Object>, Integer> rows, int countColumnIndex, long maxPerWindow) {
            for (List<Object> key : rows.keySet()) {
                if (Long.parseLong((String) key.get(countColumnIndex)) > maxPerWindow) {
                    return false;
                }
            }
            return true;
        }

        static List<QuerySpec> all() {
            List<QuerySpec> specs = new ArrayList<>();

            // ---- A. Group aggregation (async class: AsyncStateGroupAggFunction) ----

            specs.add( // 1
                    QuerySpec.diff(
                            "agg_basic",
                            "SELECT user_id, COUNT(*), SUM(amount), MIN(amount), MAX(amount) "
                                    + "FROM orders GROUP BY user_id",
                            PASS));

            specs.add( // 2
                    QuerySpec.diff(
                            "agg_composite_key",
                            "SELECT user_id, region, COUNT(*), SUM(amount) FROM orders GROUP BY user_id, region",
                            PASS));

            specs.add( // 3
                    QuerySpec.diff(
                            "agg_null_key",
                            "SELECT uname, COUNT(*), SUM(amount) FROM orders GROUP BY uname",
                            PASS));

            specs.add( // 4
                    QuerySpec.diff(
                            "agg_global", "SELECT COUNT(*), SUM(amount) FROM orders", PASS));

            // verify, resolved: distinct uses MapView data views, and the jar has no async data-view
            // class, so the planner falls back to the sync GroupAggFunction and dies at SYNC_FALLBACK.
            specs.add( // 5
                    QuerySpec.sync(
                            "agg_distinct",
                            "SELECT user_id, COUNT(DISTINCT region) FROM orders GROUP BY user_id"));

            specs.add( // 6
                    QuerySpec.diff(
                            "agg_over_agg",
                            "SELECT cnt, COUNT(*) FROM (SELECT user_id, COUNT(*) AS cnt FROM orders "
                                    + "GROUP BY user_id) GROUP BY cnt",
                            PASS));

            specs.add( // 7
                    QuerySpec.diff(
                            "agg_having_case",
                            "SELECT user_id, COUNT(*) AS cnt, "
                                    + "SUM(CASE WHEN region = 0 THEN 1 ELSE 0 END) AS region0_cnt "
                                    + "FROM orders GROUP BY user_id "
                                    + "HAVING SUM(CASE WHEN region = 0 THEN 1 ELSE 0 END) > 0",
                            PASS));

            specs.add( // 8 - order-sensitive, p=1
                    QuerySpec.diff(
                                    "agg_first_value",
                                    "SELECT user_id, FIRST_VALUE(uname), LAST_VALUE(uname) "
                                            + "FROM orders GROUP BY user_id",
                                    PASS)
                            .withParallelism(1));

            specs.add( // 9 - 1 KB state values
                    QuerySpec.diff(
                            "agg_big_values",
                            "SELECT user_id, MAX(RPAD(COALESCE(uname, 'x'), 1000, 'x')) "
                                    + "FROM orders GROUP BY user_id",
                            PASS));

            specs.add( // 10 - TtlStateFactory wrap under SQL; nothing expires in-run
                    QuerySpec.diff(
                                    "agg_ttl",
                                    "SELECT user_id, COUNT(*), SUM(amount), MIN(amount), MAX(amount) "
                                            + "FROM orders GROUP BY user_id",
                                    PASS)
                            .withConf(Map.of("table.exec.state.ttl", "1h")));

            // verify, resolved: mini-batch aggregation has no async variant, so it falls back to sync
            // and dies at SYNC_FALLBACK, the same as agg_distinct.
            specs.add( // 11
                    QuerySpec.sync(
                                    "agg_minibatch",
                                    "SELECT user_id, COUNT(*), SUM(amount), MIN(amount), MAX(amount) "
                                            + "FROM orders GROUP BY user_id")
                            .withConf(
                                    Map.of(
                                            "table.exec.mini-batch.enabled", "true",
                                            "table.exec.mini-batch.allow-latency", "1s",
                                            "table.exec.mini-batch.size", "100")));

            // ---- B. Window TVF aggregation (async classes: slicing processors only) ----

            // The plan expected PASS here: flink-table-runtime-2.3.0.jar ships AsyncStateWindowAggOperator
            // (Appendix A). It surprised (§5 preamble warns this can happen): with a 7-value GROUP BY key
            // and this row volume, Flink's default table.optimizer.agg-phase-strategy=AUTO chooses two-phase
            // local-global aggregation, and the *global* phase of that plan does not route through the async
            // operator, so createKeyedStateBackend is still called and the job dies at SYNC_FALLBACK. Forcing
            // ONE_PHASE does reach the async operator - see win_tumble_onephase_diag below - but that path
            // turned up a WRONG_RESULT, so it is not a usable workaround today.
            specs.add( // 12
                    QuerySpec.diff(
                            "win_tumble",
                            "SELECT window_start, window_end, user_id, COUNT(*), SUM(amount) "
                                    + "FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(ts), INTERVAL '5' SECOND)) "
                                    + "GROUP BY window_start, window_end, user_id",
                            SYNC_FALLBACK));

            specs.add( // 13 - same two-phase-by-default story as win_tumble
                    QuerySpec.diff(
                            "win_hop",
                            "SELECT window_start, window_end, user_id, COUNT(*), SUM(amount) "
                                    + "FROM TABLE(HOP(TABLE orders, DESCRIPTOR(ts), INTERVAL '5' SECOND, "
                                    + "INTERVAL '10' SECOND)) "
                                    + "GROUP BY window_start, window_end, user_id",
                            SYNC_FALLBACK));

            specs.add( // 14 - same two-phase-by-default story as win_tumble
                    QuerySpec.diff(
                            "win_cumulate",
                            "SELECT window_start, window_end, user_id, COUNT(*), SUM(amount) "
                                    + "FROM TABLE(CUMULATE(TABLE orders, DESCRIPTOR(ts), INTERVAL '5' SECOND, "
                                    + "INTERVAL '10' SECOND)) "
                                    + "GROUP BY window_start, window_end, user_id",
                            SYNC_FALLBACK));

            // Not one of the plan's original 39; forces single-phase aggregation so the query actually
            // reaches AsyncStateWindowAggOperator, bypassing the two-phase-by-default wall win_tumble hits.
            // Promoted from a diagnostic (diffVerify) to a permanent, pinned row by
            // WINDOW-AGG-FIX-PLAN.md: the request trace (SQL_MATRIX_DEBUG plus
            // -Dslatedb.trace.state-requests=true) and SlateDbWindowStateDump rule out a null or
            // conflicting namespace at this backend's boundary, deterministically (4/4 runs) leaving one
            // uncleared accumulator entry for whichever key's data opens the chronologically last window -
            // one that no other key's data reaches, so nothing else's timer sweep ever touches it. Traced
            // to flink-table-runtime's AsyncStateAggCombiner#asyncCombine: it registers that window's timer
            // only if `!isWindowFired(window, currentWatermark, ...)`, and by the time this window's first
            // (and only, for this key) data flows through - in the very flush the terminal watermark itself
            // triggers - that check already reads the terminal watermark as true, so registration is
            // skipped on the assumption something else already fired it. Nothing does. HashMap+async does
            // not reproduce it in this same run, for a reason this investigation did not pin down; see
            // SQL-SUPPORT-MATRIX.md's notes for the full writeup. WRONG_RESULT, not PASS: the bug is real
            // and upstream, not a doc typo.
            specs.add(
                    QuerySpec.diff(
                                    "win_tumble_onephase_diag",
                                    "SELECT window_start, window_end, user_id, COUNT(*), SUM(amount) "
                                            + "FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(ts), INTERVAL '5' SECOND)) "
                                            + "GROUP BY window_start, window_end, user_id",
                                    WRONG_RESULT)
                            .withConf(Map.of("table.optimizer.agg-phase-strategy", "ONE_PHASE")));

            specs.add( // 15 - session is unslicing; no async processor in 2.3
                    QuerySpec.sync(
                            "win_session",
                            "SELECT window_start, window_end, user_id, COUNT(*), SUM(amount) "
                                    + "FROM TABLE(SESSION(TABLE orders PARTITION BY user_id, DESCRIPTOR(ts), "
                                    + "INTERVAL '1' SECOND)) "
                                    + "GROUP BY window_start, window_end, user_id"));

            // orders' datagen rate (100000 rows/s) emits all 2000 rows in ~20ms, so the job's whole
            // data-plane lifetime is shorter than any reasonable proctime window: the one window that ever
            // opens never reaches its firing time, and Flink does not force-fire proctime timers at bounded
            // end-of-input the way it force-advances the watermark for event time (confirmed empirically:
            // both backends returned zero rows against the plan's original query). A spec-local, slower
            // source is the fix, not a smaller window - shrinking the window alone doesn't help because the
            // job's *entire* data-plane lifetime, not just the window size, is what's too short.
            // Row 17 in the generated matrix (this file's own "// N" comments run one behind from here
            // down, since win_tumble_onephase_diag above is unnumbered): COVERAGE-FOLLOWUP-PLAN.md
            // Phase 3 found the mechanism (SQL-SUPPORT-MATRIX.md's notes has the full writeup) - it is
            // Flink's own documented processing-time semantics, amplified by this backend's latency,
            // not a defect in either. KNOWN_ISSUE is this row's permanent classification, not a
            // placeholder for a future fix.
            specs.add( // 16 - SMOKE: proctime slices reassign at delayed-processing time under
                       //  backpressure; a slow backend turns a rare loss into a near-certain one
                    QuerySpec.smoke(
                                    "win_tumble_proctime",
                                    "SELECT window_start, window_end, COUNT(*) "
                                            + "FROM TABLE(TUMBLE(TABLE orders_slow, DESCRIPTOR(ptime), "
                                            + "INTERVAL '1' SECOND)) "
                                            + "GROUP BY window_start, window_end",
                                    KNOWN_ISSUE,
                                    rows ->
                                            countColumnSumInRange(rows, 2, 1500, SqlTestData.ORDERS_ROWS)
                                                    && noWindowExceeds(rows, 2, 400))
                            .withSetup(
                                    List.of(
                                            """
                                            CREATE TABLE orders_slow (
                                              id BIGINT,
                                              ptime AS PROCTIME()
                                            ) WITH (
                                              'connector' = 'datagen',
                                              'fields.id.kind' = 'sequence',
                                              'fields.id.start' = '1',
                                              'fields.id.end' = '2000',
                                              'rows-per-second' = '250'
                                            )""")));

            // verify, resolved: the legacy syntax plans to the old group-window operator
            // (window/groupwindow/operator/*), which has no async counterpart in the jar - only the
            // newer window-TVF path (window/(async/)tvf/*) does. SYNC_FALLBACK.
            specs.add( // 17
                    QuerySpec.sync(
                            "win_legacy_groupwindow",
                            "SELECT TUMBLE_START(ts, INTERVAL '5' SECOND), "
                                    + "TUMBLE_END(ts, INTERVAL '5' SECOND), user_id, COUNT(*), SUM(amount) "
                                    + "FROM orders "
                                    + "GROUP BY TUMBLE(ts, INTERVAL '5' SECOND), user_id"));

            // ---- C. Joins (async classes: regular streaming join, window join) ----

            specs.add( // 18
                    QuerySpec.diff(
                            "join_inner",
                            "SELECT o.id AS o_id, o.user_id, p.id AS p_id, p.pay_user "
                                    + "FROM orders o JOIN payments p ON o.user_id = p.pay_user",
                            PASS));

            specs.add( // 19 - null padding produces retractions
                    QuerySpec.diff(
                            "join_left",
                            "SELECT o.id AS o_id, o.user_id, p.id AS p_id, p.pay_user "
                                    + "FROM orders o LEFT JOIN payments p ON o.user_id = p.pay_user",
                            PASS));

            specs.add( // 20
                    QuerySpec.diff(
                            "join_full",
                            "SELECT o.id AS o_id, o.user_id, p.id AS p_id, p.pay_user "
                                    + "FROM orders o FULL JOIN payments p ON o.user_id = p.pay_user",
                            PASS));

            specs.add( // 21 - no async semi/anti class
                    QuerySpec.sync(
                            "join_semi",
                            "SELECT id, user_id FROM orders "
                                    + "WHERE user_id IN (SELECT pay_user FROM payments)"));

            specs.add( // 22
                    QuerySpec.sync(
                            "join_anti",
                            "SELECT id, user_id FROM orders "
                                    + "WHERE user_id NOT IN (SELECT pay_user FROM payments)"));

            specs.add( // 23 - rowtime interval join, no async class
                    QuerySpec.sync(
                            "join_interval",
                            "SELECT o.id AS o_id, o.user_id, p.id AS p_id "
                                    + "FROM orders o JOIN payments p ON o.user_id = p.pay_user "
                                    + "AND p.pay_ts BETWEEN o.ts - INTERVAL '5' SECOND AND o.ts"));

            specs.add( // 24 - window join: TUMBLE both sides, join on window bounds + key
                    QuerySpec.diff(
                            "join_window",
                            "SELECT o.window_start, o.window_end, o.user_id, o.id AS order_id, "
                                    + "p.id AS payment_id "
                                    + "FROM (SELECT window_start, window_end, id, user_id FROM "
                                    + "TABLE(TUMBLE(TABLE orders, DESCRIPTOR(ts), INTERVAL '5' SECOND))) o "
                                    + "JOIN (SELECT window_start, window_end, id, pay_user FROM "
                                    + "TABLE(TUMBLE(TABLE payments, DESCRIPTOR(pay_ts), INTERVAL '5' SECOND))) p "
                                    + "ON o.window_start = p.window_start AND o.window_end = p.window_end "
                                    + "AND o.user_id = p.pay_user",
                            PASS));

            specs.add( // 25 - temporal join against a versioned dedup view; no async class
                    QuerySpec.sync(
                                    "join_temporal",
                                    "SELECT o.id, o.user_id, r.pay_amt "
                                            + "FROM orders o "
                                            + "JOIN payments_versioned FOR SYSTEM_TIME AS OF o.ts AS r "
                                            + "ON o.user_id = r.pay_user")
                            .withSetup(
                                    List.of(
                                            "CREATE VIEW payments_versioned AS "
                                                    + "SELECT pay_user, pay_amt, pay_ts FROM ("
                                                    + "  SELECT pay_user, pay_amt, pay_ts, "
                                                    + "         ROW_NUMBER() OVER (PARTITION BY pay_user "
                                                    + "                            ORDER BY pay_ts DESC) AS rn "
                                                    + "  FROM payments"
                                                    + ") WHERE rn = 1")));

            // Lookup join is out of scope (§5.C note): needs a lookup-capable connector and keeps no
            // keyed state on the probe side.

            // ---- D. Deduplication and TopN ----

            // Surprise (§5 preamble: "any entry can in principle surprise"): the plan predicted PASS from
            // the class inventory ("rowtime dedup" is listed as async-capable), but empirically only
            // keep-LAST (#27, ORDER BY ts DESC) reaches the async class. Keep-FIRST never needs to touch
            // state again once a key's first row is seen, and that shape apparently has no async processor
            // wired up - it dies at SYNC_FALLBACK. dedup_proctime_first (#28) inherits the same limit.
            specs.add( // 26
                    QuerySpec.sync(
                            "dedup_rowtime_first",
                            "SELECT id, user_id, region, amount, uniq, uname, ts FROM ("
                                    + "  SELECT id, user_id, region, amount, uniq, uname, ts, "
                                    + "         ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY ts ASC) AS rn "
                                    + "  FROM orders"
                                    + ") WHERE rn = 1"));

            specs.add( // 27 - emits retractions
                    QuerySpec.diff(
                            "dedup_rowtime_last",
                            "SELECT id, user_id, region, amount, uniq, uname, ts FROM ("
                                    + "  SELECT id, user_id, region, amount, uniq, uname, ts, "
                                    + "         ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY ts DESC) AS rn "
                                    + "  FROM orders"
                                    + ") WHERE rn = 1",
                            PASS));

            // verify, resolved: keep-first dedup has no async class regardless of time attribute (see #26).
            specs.add( // 28
                    QuerySpec.sync(
                            "dedup_proctime_first",
                            "SELECT id, user_id FROM ("
                                    + "  SELECT id, user_id, "
                                    + "         ROW_NUMBER() OVER (PARTITION BY user_id "
                                    + "                            ORDER BY ptime ASC) AS rn "
                                    + "  FROM orders"
                                    + ") WHERE rn = 1"));

            specs.add( // 29 - TopN on the raw append stream
                    QuerySpec.diff(
                            "topn_append",
                            "SELECT id, user_id, uniq FROM ("
                                    + "  SELECT id, user_id, uniq, "
                                    + "         ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY uniq DESC) AS rn "
                                    + "  FROM orders"
                                    + ") WHERE rn <= 3",
                            PASS));

            specs.add( // 30 - FastTop1
                    QuerySpec.diff(
                            "top1_append",
                            "SELECT id, user_id, uniq FROM ("
                                    + "  SELECT id, user_id, uniq, "
                                    + "         ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY uniq DESC) AS rn "
                                    + "  FROM orders"
                                    + ") WHERE rn = 1",
                            PASS));

            specs.add( // 31 - TopN over an updating input; retractable TopN has no async class
                    QuerySpec.sync(
                            "topn_retract",
                            "SELECT user_id, cnt FROM ("
                                    + "  SELECT user_id, cnt, ROW_NUMBER() OVER (ORDER BY cnt DESC) AS rn FROM ("
                                    + "    SELECT user_id, COUNT(*) AS cnt FROM orders GROUP BY user_id"
                                    + "  )"
                                    + ") WHERE rn <= 3"));

            specs.add( // 32 - window TopN over a window TVF aggregate; window rank has no async class
                    QuerySpec.sync(
                            "topn_window",
                            "SELECT window_start, window_end, user_id, cnt FROM ("
                                    + "  SELECT window_start, window_end, user_id, cnt, "
                                    + "         ROW_NUMBER() OVER (PARTITION BY window_start, window_end "
                                    + "                            ORDER BY cnt DESC) AS rn "
                                    + "  FROM ("
                                    + "    SELECT window_start, window_end, user_id, COUNT(*) AS cnt "
                                    + "    FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(ts), INTERVAL '5' SECOND)) "
                                    + "    GROUP BY window_start, window_end, user_id"
                                    + "  )"
                                    + ") WHERE rn <= 3"));

            // ---- E. OVER aggregation and patterns (no async classes) ----

            specs.add( // 33
                    QuerySpec.sync(
                            "over_rows",
                            "SELECT user_id, SUM(amount) OVER (PARTITION BY user_id ORDER BY ts "
                                    + "ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) FROM orders"));

            specs.add( // 34
                    QuerySpec.sync(
                            "over_range",
                            "SELECT user_id, SUM(amount) OVER (PARTITION BY user_id ORDER BY ts "
                                    + "RANGE BETWEEN INTERVAL '5' SECOND PRECEDING AND CURRENT ROW) FROM orders"));

            specs.add( // 35
                    QuerySpec.sync(
                            "over_lag",
                            "SELECT user_id, LAG(amount, 1) OVER (PARTITION BY user_id ORDER BY ts) "
                                    + "FROM orders"));

            specs.add( // 36 - two-step pattern (A B) with DEFINE on amount
                    QuerySpec.sync(
                            "match_recognize",
                            "SELECT * FROM orders "
                                    + "MATCH_RECOGNIZE ("
                                    + "  PARTITION BY user_id "
                                    + "  ORDER BY ts "
                                    + "  MEASURES A.id AS a_id, B.id AS b_id "
                                    + "  PATTERN (A B) "
                                    + "  DEFINE "
                                    + "    A AS A.amount < 50, "
                                    + "    B AS B.amount >= 50"
                                    + ")"));

            // ---- F. Composition ----

            specs.add( // 37 - two async keyed operators in one job
                    QuerySpec.diff(
                            "union_two_aggs",
                            "SELECT user_id AS k, COUNT(*) AS c FROM orders GROUP BY user_id "
                                    + "UNION ALL "
                                    + "SELECT region AS k, COUNT(*) AS c FROM orders GROUP BY region",
                            PASS));

            specs.add( // 38
                    QuerySpec.diff(
                                    "agg_with_checkpoints",
                                    "SELECT user_id, COUNT(*), SUM(amount), MIN(amount), MAX(amount) "
                                            + "FROM orders GROUP BY user_id",
                                    PASS)
                            .withCheckpointing(500));

            specs.add( // 39
                    QuerySpec.diff(
                                    "join_with_checkpoints",
                                    "SELECT o.id AS o_id, o.user_id, p.id AS p_id, p.pay_user "
                                            + "FROM orders o JOIN payments p ON o.user_id = p.pay_user",
                                    PASS)
                            .withCheckpointing(500));

            return specs;
        }
    }
}
