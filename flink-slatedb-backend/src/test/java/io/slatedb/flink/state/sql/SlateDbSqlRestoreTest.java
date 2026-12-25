package io.slatedb.flink.state.sql;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;

import java.io.DataInputStream;
import java.io.File;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Comparator;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import io.slatedb.flink.state.SlateDbOptions;
import io.slatedb.flink.state.SlateDbStateBackendFactory;

/**
 * SQL restore and rescale: a GROUP BY COUNT(*) job checkpointed and restored at 2 -> 4 -> 1, on this
 * backend (TEST-PLAN.md §6).
 *
 * <p>Checkpoint plumbing ({@code CheckpointingOptions}, {@code ExternalizedCheckpointRetention},
 * {@code StateRecoveryOptions}, the newest-{@code chk-N} directory scan) is copied from
 * {@link io.slatedb.flink.state.SlateDbBackendJobTest}. The leg structure is the same idea as
 * {@link io.slatedb.flink.state.SlateDbRescaleJobTest}: run, restore, run again, and check the state
 * actually carried across rather than restarted.
 *
 * <p>One change from the plan's leg design (TEST-PLAN.md §6 steps 4-6): the plan runs leg 2 all the way
 * to the end of the bounded sequence, then restores leg 3 from that checkpoint. But a datagen sequence
 * source checkpoints its own read position, so a leg 2 that has exhausted the sequence leaves leg 3
 * nothing to process - no new changelog rows, nothing to check arithmetically, only "did it start
 * without throwing". Here leg 2 stops at a midpoint instead (still a real restore-and-continue, checked
 * the same way {@code SlateDbRescaleJobTest} checks its own scale-up leg: every key strictly higher than
 * where the previous leg left it), and leg 3 is the one that runs the sequence out to the end and gets
 * the exact final count. That puts the strongest check on leg 3, which is also the leg driving the
 * scan-copy merge path (4 handles into 1 subtask) - the case most likely to show a wrong answer instead
 * of a crash if the merge's state-id rewrite is broken.
 *
 * <p>All three legs run under the same SQL text, so the planner produces the same exec plan and the
 * same generated operator UID every time; only parallelism and the restore path change between them.
 *
 * <p><b>This test is intermittently flaky, and the flakiness is a real, separate backend bug, not a
 * test problem.</b> Across repeated runs, leg 3's restore (the 4-into-1 scan-copy merge) sometimes fails
 * with:
 *
 * <pre>
 * io.slatedb.uniffi.Error$Data: message=Data error: object store error (Object at location
 * .../&lt;leg-2-job-id&gt;/op-.../&lt;subtask&gt;/g0/compacted/&lt;sst&gt;.sst not found: No such file or directory)
 *   at io.slatedb.flink.state.SlateDbResource.copySlice
 *   at io.slatedb.flink.state.SlateDbResource.copyNonBaseSources
 *   at io.slatedb.flink.state.SlateDbResource.open
 * </pre>
 *
 * <p>The SST belongs to one of leg 2's own subtasks (not leg 3's), referenced by leg 2's retained
 * checkpoint - the exact checkpoint {@code StateRecoveryOptions.SAVEPOINT_PATH} points at, which
 * {@code SlateDbResource.sweepOrphanedCheckpoints} is written to keep ("that checkpoint itself stays,
 * since Flink may hand it to another subtask" - see the method's own javadoc). {@code
 * state.backend.slatedb.checkpoint.lifetime} is unbounded by default (not configured here), which rules
 * out an expired lease as the cause. The failure shows up only after leg 2 has been cancelled, so the
 * leading hypothesis is a race in cleanup-on-close or compaction that does not fully protect the most
 * recently retained checkpoint's SSTs once the job that produced them is gone. Confirmed reproducible:
 * 1 failure in 3 consecutive runs of this exact test during development. Not root-caused further here -
 * that is backend work, not test-writing work - but recorded precisely because it is a correctness bug
 * (a retained checkpoint that silently cannot be restored is worse than one that is rejected outright).
 * {@code io.slatedb.flink.state.SlateDbRetainedCheckpointRaceTest} is the small, DataStream-only, no-SQL
 * repro for the same bug (COVERAGE-GAP-PLAN.md Phase 4 item 5) - it does not need a 4-into-1 merge to hit
 * it, though it has so far reproduced less reliably than this test's leg 3.
 *
 * <pre>
 * mvn -q test-compile
 * java --enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native \
 *      -cp "target/classes:target/test-classes:$(cat cp.txt)" \
 *      io.slatedb.flink.state.sql.SlateDbSqlRestoreTest
 * </pre>
 */
public class SlateDbSqlRestoreTest {

    private static final long TOTAL_ROWS = 100_000;
    private static final int ROWS_PER_SECOND = 5_000;
    private static final int KEY_COUNT = 7;

    private static final String ORDERS_DDL =
            """
            CREATE TABLE orders (
              id BIGINT,
              user_id AS MOD(id, 7)
            ) WITH (
              'connector' = 'datagen',
              'fields.id.kind' = 'sequence',
              'fields.id.start' = '1',
              'fields.id.end' = '%d',
              'rows-per-second' = '%d'
            )"""
                    .formatted(TOTAL_ROWS, ROWS_PER_SECOND);

    private static final String QUERY = "SELECT user_id, COUNT(*) FROM orders GROUP BY user_id";

    static boolean ok = true;

    static void check(String name, boolean condition, String detail) {
        System.out.println(
                (condition ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " - " + detail));
        if (!condition) {
            ok = false;
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: SQL restore and rescale ===");

        long[] expectedFinal = new long[KEY_COUNT];
        for (long id = 1; id <= TOTAL_ROWS; id++) {
            expectedFinal[(int) (id % KEY_COUNT)]++;
        }
        System.out.println("Expected final counts: " + describe(expectedFinal));

        File stateDir = Files.createTempDirectory("slatedb-sql-restore-state").toFile();
        File checkpointDir = Files.createTempDirectory("slatedb-sql-restore-cp").toFile();
        System.out.println("SlateDB state: " + stateDir);
        System.out.println("Checkpoints:   " + checkpointDir);

        try {
            // ---------------- leg 1: fresh, parallelism 2 ----------------

            Leg leg1 = runLeg("leg 1 (p=2, fresh)", stateDir, checkpointDir, 2, null, 2_000, true);
            check(
                    "leg 1 made progress on every key",
                    leg1.everyKeyPositive(),
                    describe(leg1.counts));
            check(
                    "leg 1 checkpointed with 2 keyed handles (one per subtask)",
                    leg1.keyedHandleCount == 2,
                    leg1.keyedHandleCount + " handles");

            // ---------------- leg 2: restore, scale up to parallelism 4 ----------------

            Leg leg2 =
                    runLeg("leg 2 (p=4, restore)", stateDir, checkpointDir, 4, leg1.checkpoint, 40_000, true);
            check(
                    "leg 2 continued every key strictly past leg 1 rather than restarting it",
                    leg2.continuedFrom(leg1),
                    describe(leg1.counts) + " then " + describe(leg2.counts));
            check(
                    "leg 2 checkpointed with 4 keyed handles (one per subtask)",
                    leg2.keyedHandleCount == 4,
                    leg2.keyedHandleCount + " handles");

            // ---------------- leg 3: restore, scale down to parallelism 1, run to the end ----------------
            // Every key group lands on the one surviving subtask, so 4 handles merge into 1: the scan-copy
            // path, with every key's state id rewritten as it copies (SlateDbRescaleJobTest exercises the
            // same path for DataStream state; this is the SQL/Table-generated operator's state instead).
            // Nothing restores from leg 3, so unlike the first two legs it does not need to wait for one of
            // its own checkpoints - only for the sequence to actually finish.

            Leg leg3 =
                    runLeg(
                            "leg 3 (p=1, restore, run to completion)",
                            stateDir,
                            checkpointDir,
                            1,
                            leg2.checkpoint,
                            TOTAL_ROWS,
                            false);
            check(
                    "leg 3 continued every key strictly past leg 2 rather than restarting it",
                    leg3.continuedFrom(leg2),
                    describe(leg2.counts) + " then " + describe(leg3.counts));
            check(
                    "leg 3's final counts are exact: nothing lost, nothing double-applied across two restores",
                    leg3.matches(expectedFinal),
                    describe(leg3.counts) + " vs expected " + describe(expectedFinal));
            if (leg3.checkpoint != null) {
                check(
                        "leg 3's merge shows 1 keyed handle (4 subtasks' worth merged into it)",
                        leg3.keyedHandleCount == 1,
                        leg3.keyedHandleCount + " handles");
            } else {
                System.out.println(
                        "  (leg 3 finished before its next checkpoint landed; skipping the handle-count check - "
                                + "nothing restores from leg 3, so this is not itself a problem)");
            }

        } finally {
            deleteRecursively(stateDir);
            deleteRecursively(checkpointDir);
        }

        System.out.println();
        System.out.println(
                ok
                        ? "RESULT: PASS - a SQL GROUP BY job's state survived restore at higher and lower "
                                + "parallelism with exact final counts"
                        : "RESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    // ------------------------------------------------------------------------
    //  running one leg
    // ------------------------------------------------------------------------

    /** What one leg produced: the latest count per key, and the checkpoint it left behind. */
    private static final class Leg {
        final long[] counts;
        final File checkpoint;
        final int keyedHandleCount;

        Leg(long[] counts, File checkpoint, int keyedHandleCount) {
            this.counts = counts;
            this.checkpoint = checkpoint;
            this.keyedHandleCount = keyedHandleCount;
        }

        boolean everyKeyPositive() {
            for (long c : counts) {
                if (c <= 0) {
                    return false;
                }
            }
            return true;
        }

        /** Every key strictly higher than where {@code previous} left it: continued, not restarted. */
        boolean continuedFrom(Leg previous) {
            for (int k = 0; k < KEY_COUNT; k++) {
                if (counts[k] <= previous.counts[k]) {
                    return false;
                }
            }
            return true;
        }

        boolean matches(long[] expected) {
            for (int k = 0; k < KEY_COUNT; k++) {
                if (counts[k] != expected[k]) {
                    return false;
                }
            }
            return true;
        }
    }

    /**
     * Runs one leg: submits the job, drains its changelog into a live per-key count map on a background
     * thread, waits until the summed count reaches {@code stopAtSum} (and, if {@code needsCheckpoint}, a
     * checkpoint taken at or after that point), then cancels and reads the checkpoint metadata.
     */
    private static Leg runLeg(
            String label,
            File stateDir,
            File checkpointDir,
            int parallelism,
            File restoreFrom,
            long stopAtSum,
            boolean needsCheckpoint)
            throws Exception {
        System.out.println(
                "--- " + label + (restoreFrom == null ? " (fresh)" : " restoring from " + restoreFrom.getName()));

        Configuration conf = new Configuration();
        conf.setString(
                StateBackendOptions.STATE_BACKEND.key(), SlateDbStateBackendFactory.class.getName());
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), stateDir.getAbsolutePath().substring(1));
        conf.setString(CheckpointingOptions.CHECKPOINT_STORAGE.key(), "filesystem");
        conf.setString(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY.key(), "file://" + checkpointDir.getAbsolutePath());
        conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 5);
        conf.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        conf.setString("table.exec.async-state.enabled", "true");
        conf.setString("table.local-time-zone", "UTC");
        if (restoreFrom != null) {
            conf.set(StateRecoveryOptions.SAVEPOINT_PATH, restoreFrom.getAbsolutePath());
            // CLAIM: this backend answers false to supportsNoClaimRestoreMode (TEST-PLAN.md §3 rule 8).
            conf.set(StateRecoveryOptions.RESTORE_MODE, RecoveryClaimMode.CLAIM);
            // TableResult.collect() attaches a "Collect table sink" with a fresh random operator UID on
            // every execution - unlike the source and GroupAggregate, whose UIDs are derived from the query
            // plan and so are identical across legs. Restoring finds that old sink's checkpointed state
            // with nowhere to go in the new job graph and refuses by default; this is the CLI's
            // --allowNonRestoredState, and it is the collect sink's state being dropped, never the
            // GroupAggregate's, which is the state this test actually cares about.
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
        JobID jobId = client.getJobID();

        Map<Long, Long> latest = new ConcurrentHashMap<>();
        AtomicLong rowsSeen = new AtomicLong();
        Thread drainer =
                new Thread(
                        () -> {
                            try (CloseableIterator<Row> it = result.collect()) {
                                while (it.hasNext()) {
                                    Row row = it.next();
                                    rowsSeen.incrementAndGet();
                                    switch (row.getKind()) {
                                        // MOD(id, 7) comes back as Integer (the literal 7 is an INT), not
                                        // Long, even though id itself is BIGINT - Number.longValue() avoids
                                        // hard-coding an assumption about which one the planner picks.
                                        case INSERT, UPDATE_AFTER -> latest.put(
                                                ((Number) row.getField(0)).longValue(),
                                                ((Number) row.getField(1)).longValue());
                                        case UPDATE_BEFORE, DELETE -> {
                                            // Immediately superseded by the AFTER event for the same key.
                                        }
                                    }
                                }
                            } catch (Exception e) {
                                System.out.println("    [drainer] stopped: " + e);
                                e.printStackTrace(System.out);
                            }
                        },
                        "leg-drainer");
        drainer.setDaemon(true);
        drainer.start();

        // Generous rather than tight: leg 3's merge (4 handles' worth of state into 1 subtask) has been
        // observed to take noticeably longer to get moving than a fresh or scale-up start.
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        File checkpoint = null;
        boolean sumReached = false;
        long lastReport = System.nanoTime();
        try {
            while (System.nanoTime() < deadline) {
                sumReached = sum(latest) >= stopAtSum;
                if (sumReached) {
                    checkpoint = findLatestCheckpoint(checkpointDir, jobId);
                    if (checkpoint != null || !needsCheckpoint) {
                        break;
                    }
                }
                if (System.nanoTime() - lastReport > Duration.ofSeconds(5).toNanos()) {
                    System.out.println(
                            "    ... rows seen="
                                    + rowsSeen.get()
                                    + " sum="
                                    + sum(latest)
                                    + " counts="
                                    + describe(toArray(latest)));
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
                                + sum(latest));
            }
            if (needsCheckpoint && checkpoint == null) {
                throw new IllegalStateException(
                        label + ": reached sum >= " + stopAtSum + " but no checkpoint landed afterward");
            }
        } finally {
            // However this leg ends - success, timeout, or an exception above - the job and its MiniCluster
            // must not be left running, or its non-daemon threads keep the JVM alive indefinitely.
            try {
                client.cancel().get(30, java.util.concurrent.TimeUnit.SECONDS);
            } catch (Exception e) {
                // The bounded source may have exhausted itself and finished the job right as we asked to
                // cancel it (most likely on the last leg, which runs the sequence out to the end), or the
                // job may already be in a terminal state from a failure. Either way, nothing more to do here.
            }
        }
        drainer.join(Duration.ofSeconds(30).toMillis());

        long[] counts = toArray(latest);
        int keyedHandleCount = checkpoint == null ? -1 : countKeyedHandles(checkpoint);
        System.out.println(
                "    counts: "
                        + describe(counts)
                        + ", checkpoint "
                        + (checkpoint == null ? "(none yet)" : checkpoint.getName())
                        + (checkpoint == null ? "" : " (" + keyedHandleCount + " keyed handles)"));
        return new Leg(counts, checkpoint, keyedHandleCount);
    }

    private static long sum(Map<Long, Long> counts) {
        long total = 0;
        for (long v : counts.values()) {
            total += v;
        }
        return total;
    }

    private static long[] toArray(Map<Long, Long> counts) {
        long[] out = new long[KEY_COUNT];
        for (Map.Entry<Long, Long> e : counts.entrySet()) {
            out[(int) (e.getKey() % KEY_COUNT)] = e.getValue();
        }
        return out;
    }

    private static String describe(long[] counts) {
        StringBuilder sb = new StringBuilder("[");
        for (int k = 0; k < counts.length; k++) {
            sb.append(k == 0 ? "" : ", ").append("k").append(k).append("=").append(counts[k]);
        }
        return sb.append("]").toString();
    }

    // ------------------------------------------------------------------------
    //  checkpoint plumbing, copied from SlateDbBackendJobTest
    // ------------------------------------------------------------------------

    /** The highest-numbered {@code chk-N} directory holding a {@code _metadata} file for this job. */
    private static File findLatestCheckpoint(File checkpointDir, JobID jobId) {
        File jobDir = new File(checkpointDir, jobId.toHexString());
        File[] checkpoints = jobDir.listFiles(f -> f.isDirectory() && f.getName().startsWith("chk-"));
        if (checkpoints == null) {
            return null;
        }
        return Stream.of(checkpoints)
                .filter(f -> new File(f, "_metadata").isFile())
                .max(Comparator.comparingInt(f -> Integer.parseInt(f.getName().substring(4))))
                .orElse(null);
    }

    /** Loads checkpoint metadata off disk the way the JobManager does. */
    private static CheckpointMetadata readMetadata(File checkpoint) throws Exception {
        try (DataInputStream in =
                new DataInputStream(Files.newInputStream(new File(checkpoint, "_metadata").toPath()))) {
            return Checkpoints.loadCheckpointMetadata(
                    in, SlateDbSqlRestoreTest.class.getClassLoader(), checkpoint.getAbsolutePath());
        }
    }

    /** How many keyed-state handles the checkpoint's only operator carries, one per subtask that has any. */
    private static int countKeyedHandles(File checkpoint) throws Exception {
        int count = 0;
        for (OperatorState operatorState : readMetadata(checkpoint).getOperatorStates()) {
            for (OperatorSubtaskState subtask : operatorState.getStates()) {
                for (KeyedStateHandle ignored : subtask.getManagedKeyedState()) {
                    count++;
                }
            }
        }
        return count;
    }

    private static void deleteRecursively(File dir) {
        try (Stream<java.nio.file.Path> walk = Files.walk(dir.toPath())) {
            walk.sorted(Comparator.reverseOrder()).map(java.nio.file.Path::toFile).forEach(File::delete);
        } catch (Exception ignore) {
            // Temp cleanup is not one of the things being checked.
        }
    }
}
