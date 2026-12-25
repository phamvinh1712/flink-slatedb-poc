package io.slatedb.flink.state.sql;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import io.slatedb.flink.state.SlateDbOptions;
import io.slatedb.flink.state.SlateDbStateBackendFactory;

/**
 * MIGRATION-PLAN.md Phase 4 step 5, empirical: {@code agg_basic}'s query run synchronously on
 * RocksDB, stopped with a canonical savepoint, restored with async state on SlateDB. Sync {@code
 * GroupAggFunction} and async {@code AsyncStateGroupAggFunction} both name their accumulator state
 * {@code "accState"} (a {@code ValueStateDescriptor}, v1 and v2 respectively, over the same generated
 * {@code RowData} accumulator type) - whether that is enough for the restore to line up correctly, or
 * whether the two operators disagree somewhere else and the state gets dropped, is what this leg
 * checks. Not root-caused further either way; this only records what happens.
 *
 * <p>Leg 1 stops partway through a bounded sequence, so a restore that silently drops the
 * accumulator and starts over cannot be confused with one that actually continued: leg 2 runs the
 * sequence out to the end, and only a true continuation lands on the exact expected totals - a
 * dropped accumulator undercounts by exactly leg 1's own contribution. {@code
 * StateRecoveryOptions.SAVEPOINT_IGNORE_UNCLAIMED_STATE} is set for the same reason it is in {@link
 * SlateDbSqlRestoreTest}: the ad-hoc "Collect table sink" gets a fresh random UID every run, unrelated
 * to the aggregate under test, and this flag keeps that from being conflated with a real mismatch.
 *
 * <pre>
 * mvn -q test-compile
 * java --enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native \
 *      -cp "target/classes:target/test-classes:$(cat cp.txt)" \
 *      io.slatedb.flink.state.sql.SlateDbSqlMigrationTest
 * </pre>
 */
public class SlateDbSqlMigrationTest {

    private static final long TOTAL_ROWS = 100_000;
    private static final int ROWS_PER_SECOND = 5_000;
    private static final int KEY_COUNT = 7;
    private static final long LEG1_STOP_SUM = 30_000;

    private static final String ORDERS_DDL =
            """
            CREATE TABLE orders (
              id BIGINT,
              user_id AS MOD(id, 7),
              amount AS CAST(MOD(id, 100) AS DECIMAL(10, 2))
            ) WITH (
              'connector' = 'datagen',
              'fields.id.kind' = 'sequence',
              'fields.id.start' = '1',
              'fields.id.end' = '%d',
              'rows-per-second' = '%d'
            )"""
                    .formatted(TOTAL_ROWS, ROWS_PER_SECOND);

    // agg_basic, verbatim (SQL-SUPPORT-MATRIX.md row 1).
    private static final String QUERY =
            "SELECT user_id, COUNT(*), SUM(amount), MIN(amount), MAX(amount) FROM orders GROUP BY user_id";

    static boolean ok = true;

    static void check(String name, boolean condition, String detail) {
        System.out.println(
                (condition ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " - " + detail));
        if (!condition) {
            ok = false;
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: SQL migration (RocksDB sync -> SlateDB async) ===");

        Agg[] expected = expectedFinal();
        System.out.println("Expected final: " + describe(expected));

        File rocksCheckpointDir = Files.createTempDirectory("slatedb-sql-migration-rocks-cp").toFile();
        File savepointDir = Files.createTempDirectory("slatedb-sql-migration-sp").toFile();
        File savepointCopy = Files.createTempDirectory("slatedb-sql-migration-sp-copy").toFile();
        File slateStateDir = Files.createTempDirectory("slatedb-sql-migration-slate").toFile();
        File slateCheckpointDir = Files.createTempDirectory("slatedb-sql-migration-slate-cp").toFile();

        try {
            // ---------------- leg 1: RocksDB, synchronous, stop partway, canonical savepoint ----------------

            Leg leg1 =
                    runLeg(
                            "leg 1 (RocksDB, sync, p=2)",
                            rocksDbConf(rocksCheckpointDir),
                            2,
                            null,
                            LEG1_STOP_SUM,
                            savepointDir);
            check("leg 1 made progress on every key", leg1.everyKeyPositive(), describe(leg1.aggs));
            check("leg 1 produced a canonical savepoint", leg1.savepointPath != null, "");

            if (leg1.savepointPath == null) {
                System.out.println();
                System.out.println("RESULT: FAIL - leg 1 never produced a canonical savepoint to restore");
                System.exit(1);
                return;
            }
            copyDirectory(asLocalFile(leg1.savepointPath), savepointCopy);

            // ---------------- leg 2: SlateDB, async, restore CLAIM, run to completion ----------------------

            Leg leg2;
            try {
                leg2 =
                        runLeg(
                                "leg 2 (SlateDB, async, p=2, restore)",
                                slateDbConf(slateStateDir, slateCheckpointDir),
                                2,
                                savepointCopy,
                                TOTAL_ROWS,
                                null);
            } catch (Exception e) {
                check("leg 2 restore ran without throwing", false, describeFailure(e));
                System.out.println();
                System.out.println(
                        "RESULT: SQL jobs do not migrate - restoring agg_basic's canonical savepoint into "
                                + "SlateDB threw: "
                                + describeFailure(e));
                System.exit(1);
                return;
            }

            check(
                    "leg 2 continued every key strictly past leg 1 rather than restarting it",
                    leg2.continuedFrom(leg1),
                    describe(leg1.aggs) + " then " + describe(leg2.aggs));
            check(
                    "leg 2's final aggregates are exact: accumulator state carried the migration correctly",
                    leg2.matches(expected),
                    describe(leg2.aggs) + " vs expected " + describe(expected));
        } finally {
            deleteRecursively(rocksCheckpointDir);
            deleteRecursively(savepointDir);
            deleteRecursively(savepointCopy);
            deleteRecursively(slateStateDir);
            deleteRecursively(slateCheckpointDir);
        }

        System.out.println();
        System.out.println(
                ok
                        ? "RESULT: SQL jobs migrate - agg_basic's canonical savepoint restored into SlateDB "
                                + "with async state and continued with exact final aggregates"
                        : "RESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    // ------------------------------------------------------------------------
    //  per-key aggregate, expected vs observed
    // ------------------------------------------------------------------------

    private record Agg(long count, double sum, double min, double max) {}

    private static Agg[] expectedFinal() {
        long[] count = new long[KEY_COUNT];
        double[] sum = new double[KEY_COUNT];
        double[] min = new double[KEY_COUNT];
        double[] max = new double[KEY_COUNT];
        Arrays.fill(min, Double.MAX_VALUE);
        Arrays.fill(max, -Double.MAX_VALUE);
        for (long id = 1; id <= TOTAL_ROWS; id++) {
            int u = (int) (id % KEY_COUNT);
            double amount = id % 100;
            count[u]++;
            sum[u] += amount;
            min[u] = Math.min(min[u], amount);
            max[u] = Math.max(max[u], amount);
        }
        Agg[] out = new Agg[KEY_COUNT];
        for (int k = 0; k < KEY_COUNT; k++) {
            out[k] = new Agg(count[k], sum[k], min[k], max[k]);
        }
        return out;
    }

    private static String describe(Agg[] rows) {
        StringBuilder sb = new StringBuilder("[");
        for (int k = 0; k < rows.length; k++) {
            sb.append(k == 0 ? "" : ", ").append("k").append(k).append("=").append(rows[k]);
        }
        return sb.append("]").toString();
    }

    private static String describeFailure(Throwable t) {
        StringBuilder sb = new StringBuilder(t.toString());
        Throwable cause = t.getCause();
        while (cause != null && cause != t) {
            sb.append(" <- ").append(cause);
            cause = cause.getCause();
        }
        return sb.toString();
    }

    // ------------------------------------------------------------------------
    //  running one leg
    // ------------------------------------------------------------------------

    /** What one leg produced: the latest per-key aggregates, and the canonical savepoint it left behind
     * (only requested for leg 1; {@code null} otherwise). */
    private static final class Leg {
        final Agg[] aggs;
        final String savepointPath;

        Leg(Agg[] aggs, String savepointPath) {
            this.aggs = aggs;
            this.savepointPath = savepointPath;
        }

        boolean everyKeyPositive() {
            for (Agg a : aggs) {
                if (a == null || a.count() <= 0) {
                    return false;
                }
            }
            return true;
        }

        /** Every key strictly higher than where {@code previous} left it: continued, not restarted. */
        boolean continuedFrom(Leg previous) {
            for (int k = 0; k < KEY_COUNT; k++) {
                if (aggs[k] == null || previous.aggs[k] == null || aggs[k].count() <= previous.aggs[k].count()) {
                    return false;
                }
            }
            return true;
        }

        boolean matches(Agg[] expected) {
            for (int k = 0; k < KEY_COUNT; k++) {
                Agg a = aggs[k];
                Agg e = expected[k];
                if (a == null
                        || a.count() != e.count()
                        || a.sum() != e.sum()
                        || a.min() != e.min()
                        || a.max() != e.max()) {
                    return false;
                }
            }
            return true;
        }
    }

    /**
     * Runs one leg: submits the SQL job, drains its changelog into a live per-key aggregate map on a
     * background thread, waits until the summed count reaches {@code stopAtSum}, optionally triggers a
     * canonical savepoint, then cancels (a no-op if the bounded source already finished the job on its
     * own, which is expected when {@code stopAtSum} is the full row count).
     */
    private static Leg runLeg(
            String label,
            Configuration conf,
            int parallelism,
            File restoreFrom,
            long stopAtSum,
            File savepointDir)
            throws Exception {
        System.out.println(
                "--- " + label + (restoreFrom == null ? " (fresh)" : " restoring from " + restoreFrom.getName()));

        if (restoreFrom != null) {
            conf.set(StateRecoveryOptions.SAVEPOINT_PATH, restoreFrom.getAbsolutePath());
            // CLAIM: this backend answers false to supportsNoClaimRestoreMode (TEST-PLAN.md §3 rule 8).
            conf.set(StateRecoveryOptions.RESTORE_MODE, RecoveryClaimMode.CLAIM);
            // The Collect sink gets a fresh random UID every run; only its state is expected to go
            // unclaimed here (see the class javadoc).
            conf.set(StateRecoveryOptions.SAVEPOINT_IGNORE_UNCLAIMED_STATE, true);
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(parallelism, conf);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(500, CheckpointingMode.EXACTLY_ONCE);

        StreamTableEnvironment tEnv =
                StreamTableEnvironment.create(env, EnvironmentSettings.newInstance().inStreamingMode().build());
        tEnv.executeSql(ORDERS_DDL);
        TableResult result = tEnv.executeSql(QUERY);
        JobClient client = result.getJobClient().orElseThrow();

        Map<Integer, Agg> latest = new ConcurrentHashMap<>();
        AtomicLong rowsSeen = new AtomicLong();
        Thread drainer =
                new Thread(
                        () -> {
                            try (CloseableIterator<Row> it = result.collect()) {
                                while (it.hasNext()) {
                                    Row row = it.next();
                                    rowsSeen.incrementAndGet();
                                    switch (row.getKind()) {
                                        case INSERT, UPDATE_AFTER -> latest.put(
                                                ((Number) row.getField(0)).intValue(),
                                                new Agg(
                                                        ((Number) row.getField(1)).longValue(),
                                                        ((Number) row.getField(2)).doubleValue(),
                                                        ((Number) row.getField(3)).doubleValue(),
                                                        ((Number) row.getField(4)).doubleValue()));
                                        case UPDATE_BEFORE, DELETE -> {
                                            // Immediately superseded by the AFTER event for the same key.
                                        }
                                    }
                                }
                            } catch (Exception e) {
                                System.out.println("    [drainer] stopped: " + e);
                            }
                        },
                        "leg-drainer");
        drainer.setDaemon(true);
        drainer.start();

        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        String savepointPath = null;
        boolean sumReached = false;
        long lastReport = System.nanoTime();
        try {
            while (System.nanoTime() < deadline) {
                sumReached = sumCounts(latest) >= stopAtSum;
                if (sumReached) {
                    break;
                }
                if (System.nanoTime() - lastReport > Duration.ofSeconds(5).toNanos()) {
                    System.out.println("    ... rows seen=" + rowsSeen.get() + " sum=" + sumCounts(latest));
                    lastReport = System.nanoTime();
                }
                Thread.sleep(100);
            }
            if (!sumReached) {
                throw new IllegalStateException(
                        label
                                + ": stop condition (sum >= "
                                + stopAtSum
                                + ") never reached; rows seen="
                                + rowsSeen.get()
                                + " sum="
                                + sumCounts(latest));
            }
            if (savepointDir != null) {
                savepointPath =
                        client.triggerSavepoint(savepointDir.getAbsolutePath(), SavepointFormatType.CANONICAL)
                                .get(30, TimeUnit.SECONDS);
            }
        } finally {
            try {
                client.cancel().get(30, TimeUnit.SECONDS);
            } catch (Exception e) {
                // The bounded source may have already finished the job on its own (expected for the leg
                // that runs the sequence out to the end), or the job may already be terminal from a
                // failure. Either way, nothing more to do here.
            }
        }
        drainer.join(Duration.ofSeconds(30).toMillis());

        Agg[] rows = new Agg[KEY_COUNT];
        for (Map.Entry<Integer, Agg> e : latest.entrySet()) {
            rows[e.getKey()] = e.getValue();
        }
        System.out.println(
                "    aggregates: " + describe(rows) + (savepointPath == null ? "" : ", savepoint " + savepointPath));
        return new Leg(rows, savepointPath);
    }

    private static long sumCounts(Map<Integer, Agg> latest) {
        long total = 0;
        for (Agg a : latest.values()) {
            total += a.count();
        }
        return total;
    }

    // ------------------------------------------------------------------------------------------
    // Configuration
    // ------------------------------------------------------------------------------------------

    private static Configuration rocksDbConf(File checkpointDir) {
        Configuration conf = new Configuration();
        conf.setString(StateBackendOptions.STATE_BACKEND.key(), "rocksdb");
        conf.setString(RestartStrategyOptions.RESTART_STRATEGY.key(), "none");
        conf.setString("table.exec.async-state.enabled", "false");
        conf.setString("table.local-time-zone", "UTC");
        withCheckpointing(conf, checkpointDir);
        return conf;
    }

    private static Configuration slateDbConf(File stateDir, File checkpointDir) {
        Configuration conf = new Configuration();
        conf.setString(StateBackendOptions.STATE_BACKEND.key(), SlateDbStateBackendFactory.class.getName());
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), stateDir.getAbsolutePath().substring(1));
        conf.setString(RestartStrategyOptions.RESTART_STRATEGY.key(), "none");
        conf.setString("table.exec.async-state.enabled", "true");
        conf.setString("table.local-time-zone", "UTC");
        withCheckpointing(conf, checkpointDir);
        return conf;
    }

    private static void withCheckpointing(Configuration conf, File checkpointDir) {
        conf.setString(CheckpointingOptions.CHECKPOINT_STORAGE.key(), "filesystem");
        conf.setString(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY.key(), "file://" + checkpointDir.getAbsolutePath());
        conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 5);
        conf.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
    }

    // ------------------------------------------------------------------------------------------
    // Disk bookkeeping
    // ------------------------------------------------------------------------------------------

    /** {@code triggerSavepoint} returns a {@code file:}-qualified path; {@code new File(...)} on it looks
     * for a literal directory named {@code file:}. Strips the scheme so the path can be copied on disk. */
    private static File asLocalFile(String path) {
        String stripped = path.startsWith("file:") ? path.replaceFirst("^file:/+", "/") : path;
        return new File(stripped);
    }

    /** Copies a savepoint directory so a CLAIM restore can consume the copy and leave the original intact. */
    private static void copyDirectory(File source, File target) throws Exception {
        List<Path> paths;
        try (Stream<Path> walk = Files.walk(source.toPath())) {
            paths = walk.collect(Collectors.toList());
        }
        for (Path src : paths) {
            Path dest = target.toPath().resolve(source.toPath().relativize(src));
            if (Files.isDirectory(src)) {
                Files.createDirectories(dest);
            } else {
                Files.createDirectories(dest.getParent());
                Files.copy(src, dest, StandardCopyOption.COPY_ATTRIBUTES);
            }
        }
    }

    private static void deleteRecursively(File dir) {
        try (Stream<Path> walk = Files.walk(dir.toPath())) {
            walk.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
        } catch (Exception ignore) {
            // Temp cleanup is not one of the things being checked.
        }
    }
}
