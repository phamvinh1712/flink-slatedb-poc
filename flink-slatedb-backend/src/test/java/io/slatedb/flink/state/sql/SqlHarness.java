package io.slatedb.flink.state.sql;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;

import io.slatedb.flink.state.SlateDbOptions;
import io.slatedb.flink.state.SlateDbStateBackendFactory;

/**
 * Runs one SQL query on one backend, and classifies a spec by comparing SlateDB against HashMap
 * (TEST-PLAN.md §4, §4.5, §4.7).
 */
final class SqlHarness {

    private SqlHarness() {}

    enum Classification {
        PASS,
        SYNC_FALLBACK,
        WRONG_RESULT,
        /** An {@code expect}-only value (COVERAGE-FOLLOWUP-PLAN.md Phase 2): a spec pinned here allows
         * either {@code PASS} or {@code WRONG_RESULT} as {@code actual}, until whatever phase owns the
         * row lands a root cause. {@link #classify} never returns this as an {@code actual}. */
        KNOWN_ISSUE,
        ERROR,
        SPEC_BROKEN
    }

    enum Cmp {
        DIFF,
        SMOKE
    }

    /** One query to run on both backends and classify. Immutable; the {@code with*} methods return copies. */
    static final class QuerySpec {
        final String name;
        final List<String> setup;
        final String sql;
        final int parallelism;
        final Classification expect;
        final Cmp cmp;
        final Map<String, String> extraConf;
        final long checkpointIntervalMs;
        final Predicate<Map<List<Object>, Integer>> invariant;

        private QuerySpec(
                String name,
                List<String> setup,
                String sql,
                int parallelism,
                Classification expect,
                Cmp cmp,
                Map<String, String> extraConf,
                long checkpointIntervalMs,
                Predicate<Map<List<Object>, Integer>> invariant) {
            this.name = name;
            this.setup = setup;
            this.sql = sql;
            this.parallelism = parallelism;
            this.expect = expect;
            this.cmp = cmp;
            this.extraConf = extraConf;
            this.checkpointIntervalMs = checkpointIntervalMs;
            this.invariant = invariant;
        }

        /** A query whose output is compared row-for-row between backends. */
        static QuerySpec diff(String name, String sql, Classification expect) {
            return new QuerySpec(name, List.of(), sql, 2, expect, Cmp.DIFF, Map.of(), 0L, null);
        }

        /** A query expected to die with the async-only message on this backend; nothing to compare. */
        static QuerySpec sync(String name, String sql) {
            return new QuerySpec(
                    name, List.of(), sql, 2, Classification.SYNC_FALLBACK, Cmp.DIFF, Map.of(), 0L, null);
        }

        /**
         * A query with no expectation pinned yet (TEST-PLAN.md's "verify" rows). {@code expect} is left
         * null; the driver records the actual classification without judging it as pass or fail. Once run,
         * the expectation should be filled in with what actually happened, via {@link #withExpect}.
         */
        static QuerySpec diffVerify(String name, String sql) {
            return new QuerySpec(name, List.of(), sql, 2, null, Cmp.DIFF, Map.of(), 0L, null);
        }

        static QuerySpec smokeVerify(String name, String sql, Predicate<Map<List<Object>, Integer>> invariant) {
            return new QuerySpec(name, List.of(), sql, 2, null, Cmp.SMOKE, Map.of(), 0L, invariant);
        }

        QuerySpec withExpect(Classification expect) {
            return new QuerySpec(
                    name, setup, sql, parallelism, expect, cmp, extraConf, checkpointIntervalMs, invariant);
        }

        /** A proctime query, checked with an invariant over the materialized multiset instead of equality. */
        static QuerySpec smoke(
                String name,
                String sql,
                Classification expect,
                Predicate<Map<List<Object>, Integer>> invariant) {
            return new QuerySpec(name, List.of(), sql, 2, expect, Cmp.SMOKE, Map.of(), 0L, invariant);
        }

        QuerySpec withParallelism(int p) {
            return new QuerySpec(
                    name, setup, sql, p, expect, cmp, extraConf, checkpointIntervalMs, invariant);
        }

        QuerySpec withConf(Map<String, String> conf) {
            return new QuerySpec(
                    name, setup, sql, parallelism, expect, cmp, conf, checkpointIntervalMs, invariant);
        }

        QuerySpec withCheckpointing(long intervalMs) {
            return new QuerySpec(
                    name, setup, sql, parallelism, expect, cmp, extraConf, intervalMs, invariant);
        }

        /** Extra DDL/view statements run after the two base tables, before {@link #sql}. */
        QuerySpec withSetup(List<String> setup) {
            return new QuerySpec(
                    name, setup, sql, parallelism, expect, cmp, extraConf, checkpointIntervalMs, invariant);
        }
    }

    /** Result of one run: either a materialized multiset, or the failure that killed the job. */
    record Outcome(Map<List<Object>, Integer> rows, Throwable failure) {
        boolean failed() {
            return failure != null;
        }

        boolean failedSyncOnly() {
            return failure != null
                    && rootMessage(failure).startsWith("The SlateDB state backend is async-only");
        }
    }

    /** What actually happened for a spec, next to what the spec expected. */
    record Result(QuerySpec spec, Classification actual, String detail) {
        /**
         * A "verify" spec (null expectation) always records as ok; there is nothing to fail against yet.
         * A {@code KNOWN_ISSUE} expectation is ok for {@code PASS} or {@code WRONG_RESULT} alike - anything
         * else (a {@code SYNC_FALLBACK}, an {@code ERROR}) is still a new failure mode and still fails the
         * row.
         */
        boolean ok() {
            if (spec.expect == null) {
                return true;
            }
            if (spec.expect == Classification.KNOWN_ISSUE) {
                return actual == Classification.PASS || actual == Classification.WRONG_RESULT;
            }
            return actual == spec.expect;
        }

        boolean isVerify() {
            return spec.expect == null;
        }
    }

    static Configuration slatedbConf(File root) {
        Configuration conf = new Configuration();
        conf.setString(
                StateBackendOptions.STATE_BACKEND.key(), SlateDbStateBackendFactory.class.getName());
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), root.getAbsolutePath().substring(1));
        return conf;
    }

    private static Configuration hashMapConf() {
        Configuration conf = new Configuration();
        conf.setString(StateBackendOptions.STATE_BACKEND.key(), "hashmap");
        return conf;
    }

    private static Configuration withCommon(Configuration backendConf, QuerySpec spec, boolean asyncEnabled) {
        Configuration conf = new Configuration(backendConf);
        conf.setString("table.exec.async-state.enabled", Boolean.toString(asyncEnabled));
        conf.setString("table.local-time-zone", "UTC");
        conf.setString("table.exec.mini-batch.enabled", "false");
        spec.extraConf.forEach(conf::setString);
        return conf;
    }

    /**
     * Classifies a spec: runs it on SlateDB, then (unless SlateDB itself hit the async-only wall) on
     * HashMap (or a cached baseline of that run, see {@link #baseline}), compares, and triangulates a
     * mismatch with a third HashMap-async run (§4.7).
     */
    static Result classify(QuerySpec spec, Configuration slatedbBackendConf) {
        Outcome slate = runOne(withCommon(slatedbBackendConf, spec, true), spec);

        if (slate.failed()) {
            if (slate.failedSyncOnly()) {
                return new Result(spec, Classification.SYNC_FALLBACK, rootMessage(slate.failure()));
            }
            return new Result(spec, Classification.ERROR, describe(slate.failure()));
        }

        Outcome base = baseline(spec);
        if (base.failed()) {
            return new Result(spec, Classification.SPEC_BROKEN, describe(base.failure()));
        }
        if (System.getenv("SQL_MATRIX_DEBUG") != null) {
            System.out.println("    [debug] " + spec.name + " slate.rows=" + slate.rows());
            System.out.println("    [debug] " + spec.name + " base.rows =" + base.rows());
        }

        boolean matches;
        try {
            matches =
                    spec.cmp == Cmp.SMOKE
                            ? spec.invariant.test(slate.rows())
                            : slate.rows().equals(base.rows());
        } catch (RuntimeException e) {
            // A spec-authoring bug (e.g. a SMOKE invariant that assumes a column shape the query
            // doesn't have) should fail just this spec, not the whole matrix run.
            return new Result(spec, Classification.ERROR, "invariant/comparison threw: " + describe(e));
        }
        if (matches) {
            return new Result(spec, Classification.PASS, "");
        }

        // Triangulate: same async operator, known-good store. If it agrees with the sync baseline (DIFF)
        // or still satisfies the invariant (SMOKE), the async operator is fine and the bug is in this
        // backend; if it disagrees the same way, the bug is upstream in Flink's async operator.
        Outcome hashAsync = runOne(withCommon(hashMapConf(), spec, true), spec);
        String note;
        if (hashAsync.failed()) {
            note = "third run (hashmap+async) failed: " + describe(hashAsync.failure());
        } else if (spec.cmp == Cmp.SMOKE) {
            note =
                    spec.invariant.test(hashAsync.rows())
                            ? "third run (hashmap+async) satisfies the invariant -> bug is in this backend"
                            : "third run (hashmap+async) also violates the invariant -> bug is in Flink's async operator";
        } else {
            note =
                    hashAsync.rows().equals(base.rows())
                            ? "third run (hashmap+async) matches the sync baseline -> bug is in this backend"
                            : "third run (hashmap+async) mismatches the same way -> bug is in Flink's async operator";
        }
        return new Result(spec, Classification.WRONG_RESULT, note);
    }

    /** TEST-SPEED-PLAN.md phase 2. Committed to git so a planner-behavior change shows up as a diff. */
    private static final File BASELINE_DIR = new File("src/test/resources/sql-baselines");

    /**
     * The HashMap-backend rows a spec compares against. A DIFF spec's baseline is a pure function of the
     * spec, so it is read from {@code BASELINE_DIR/<name>.tsv} whenever that file exists and
     * {@code SQL_MATRIX_REGEN} is unset; otherwise (a missing file - e.g. a spec added since the last
     * regen - or {@code SQL_MATRIX_REGEN=1}) it runs live and the file is (re)written, so a first run
     * after adding a spec needs no extra step and a later run leaves a committed baseline alone. A
     * SMOKE spec's own invariant never reads this value - {@link #classify} tests it against
     * {@code slate.rows()} directly, and triangulation tests it against {@code hashAsync.rows()} - so it
     * always runs live; that is also the only place a broken SMOKE spec (a HashMap-side crash unrelated
     * to this backend) still surfaces as SPEC_BROKEN.
     */
    private static Outcome baseline(QuerySpec spec) {
        boolean cacheable = spec.cmp == Cmp.DIFF;
        if (cacheable && baselineFile(spec.name).isFile() && System.getenv("SQL_MATRIX_REGEN") == null) {
            return new Outcome(readBaseline(spec.name), null);
        }
        Outcome base = runOne(withCommon(hashMapConf(), spec, false), spec);
        if (cacheable && !base.failed()) {
            writeBaseline(spec.name, base.rows());
        }
        return base;
    }

    private static File baselineFile(String specName) {
        return new File(BASELINE_DIR, specName + ".tsv");
    }

    /**
     * One line per distinct materialized row: the multiplicity count, a tab, then each field joined by
     * {@code |}. Every {@code SqlTestData} column is numeric, a computed epoch-millis timestamp, or the
     * fixed {@code uname} enum ({@code u-0}..{@code u-6}, or null) - none ever contains a literal pipe -
     * so this stays both unambiguous and, unlike a control-character delimiter, actually readable in a
     * git diff. Lines sorted before writing so a regeneration only changes the file - and shows up as a
     * real diff - when the row set itself changes, not whenever HashMap's iteration order happens to
     * differ between two runs.
     */
    private static void writeBaseline(String specName, Map<List<Object>, Integer> rows) {
        List<String> lines = new ArrayList<>();
        for (Map.Entry<List<Object>, Integer> e : rows.entrySet()) {
            lines.add(
                    e.getValue()
                            + "\t"
                            + String.join("|", e.getKey().stream().map(Object::toString).toList()));
        }
        Collections.sort(lines);
        try {
            Files.createDirectories(BASELINE_DIR.toPath());
            Files.writeString(
                    baselineFile(specName).toPath(), lines.isEmpty() ? "" : String.join("\n", lines) + "\n");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static Map<List<Object>, Integer> readBaseline(String specName) {
        try {
            Map<List<Object>, Integer> rows = new HashMap<>();
            for (String line : Files.readAllLines(baselineFile(specName).toPath())) {
                if (line.isEmpty()) {
                    continue;
                }
                int tab = line.indexOf('\t');
                int count = Integer.parseInt(line.substring(0, tab));
                List<Object> key =
                        new ArrayList<>(Arrays.asList(line.substring(tab + 1).split("\\|", -1)));
                rows.put(key, count);
            }
            return rows;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static Outcome runOne(Configuration conf, QuerySpec spec) {
        boolean debug = System.getenv("SQL_MATRIX_DEBUG") != null;
        long startNanos = System.nanoTime();
        try {
            StreamExecutionEnvironment env =
                    StreamExecutionEnvironment.createLocalEnvironment(spec.parallelism, conf);
            env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
            if (spec.checkpointIntervalMs > 0) {
                env.enableCheckpointing(spec.checkpointIntervalMs, CheckpointingMode.EXACTLY_ONCE);
            }
            StreamTableEnvironment tEnv =
                    StreamTableEnvironment.create(env, EnvironmentSettings.newInstance().inStreamingMode().build());
            tEnv.executeSql(SqlTestData.ORDERS_DDL);
            tEnv.executeSql(SqlTestData.PAYMENTS_DDL);
            for (String statement : spec.setup) {
                tEnv.executeSql(statement);
            }
            TableResult result = tEnv.executeSql(spec.sql);
            long submittedNanos = System.nanoTime();

            Map<List<Object>, Integer> acc = new HashMap<>();
            try (CloseableIterator<Row> it = result.collect()) {
                while (it.hasNext()) {
                    Row row = it.next();
                    List<Object> key = normalize(row);
                    switch (row.getKind()) {
                        case INSERT, UPDATE_AFTER -> acc.merge(key, 1, Integer::sum);
                        case UPDATE_BEFORE, DELETE -> acc.merge(key, -1, Integer::sum);
                    }
                }
            }
            acc.values().removeIf(v -> v == 0);
            if (debug) {
                double startupSecs = (submittedNanos - startNanos) / 1e9;
                double runSecs = (System.nanoTime() - submittedNanos) / 1e9;
                System.out.printf(
                        "    [debug] %s startup=%.1fs run=%.1fs%n", spec.name, startupSecs, runSecs);
            }
            return new Outcome(acc, null);
        } catch (Throwable t) {
            return new Outcome(null, t);
        }
    }

    /** Every field via {@code Objects.toString}, timestamps normalized to epoch millis first (§4.4). */
    private static List<Object> normalize(Row row) {
        List<Object> key = new ArrayList<>(row.getArity());
        for (int i = 0; i < row.getArity(); i++) {
            key.add(Objects.toString(asComparable(row.getField(i))));
        }
        return key;
    }

    private static Object asComparable(Object v) {
        if (v instanceof Instant i) {
            return i.toEpochMilli();
        }
        if (v instanceof OffsetDateTime odt) {
            return odt.toInstant().toEpochMilli();
        }
        if (v instanceof LocalDateTime ldt) {
            // table.local-time-zone is pinned to UTC (Ground rule 10), so this conversion is the same
            // instant every run rather than one that depends on the machine's default zone.
            return ldt.toInstant(ZoneOffset.UTC).toEpochMilli();
        }
        return v;
    }

    static Throwable rootCause(Throwable t) {
        Throwable r = t;
        while (r.getCause() != null && r.getCause() != r) {
            r = r.getCause();
        }
        return r;
    }

    static String rootMessage(Throwable t) {
        Throwable r = rootCause(t);
        return r.getMessage() == null ? r.getClass().getName() : r.getMessage();
    }

    static String describe(Throwable t) {
        Throwable r = rootCause(t);
        return r.getClass().getSimpleName() + ": " + (r.getMessage() == null ? "" : r.getMessage());
    }
}
