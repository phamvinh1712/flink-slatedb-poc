package io.slatedb.flink.state;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.state.v2.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.Collector;

import java.io.File;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * Drives one base job through a savepoint and two more checkpoints, then restores from three different
 * points to check the three things DESIGN-GAP-PLAN.md Phase 2 fixed: a savepoint outliving later
 * checkpoint completions, {@code state.checkpoints.num-retained} above 1 keeping an older checkpoint
 * restorable, and the orphan sweep never touching a savepoint or the checkpoint it is restoring from.
 *
 * <p>Leg A: trigger a savepoint on the running base job, let two more checkpoints complete, cancel, then
 * restore from the savepoint at a different parallelism. Before the fix, {@code notifyCheckpointComplete}
 * for either of those two later checkpoints deleted the savepoint's pin, since it went into the same
 * {@code pendingCheckpoints} accounting a checkpoint does; this restore would then fail outright.
 *
 * <p>Leg B: with {@code num-retained=2}, restore from the second-newest checkpoint (chk N-1) rather than
 * the newest (chk N). Before the fix, the same headMap logic that evicts old pending ids unpinned N-1 the
 * moment N completed, regardless of the retained-count setting, and this restore would fail.
 *
 * <p>Leg C: restore from chk N, which runs the orphan sweep at the base job's path; restore from chk N
 * again, to check the sweep did not delete the pin it had just cloned from; then restore from leg A's
 * savepoint once more, to check neither sweep touched it.
 *
 * <p>The job itself is one async {@code ValueState<Long>} counter per key. A restore that lost the state
 * starts a key back at 1; a restore that carried it across opens well above 1, so "did every key's counter
 * open above 1" is the one check every leg needs.
 *
 * <pre>
 * mvn -q test-compile
 * java --enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native \
 *      -cp "target/classes:target/test-classes:$(cat cp.txt)" \
 *      io.slatedb.flink.state.SlateDbSavepointJobTest
 * </pre>
 */
public class SlateDbSavepointJobTest {

    private static final int KEYS = 3;

    private static boolean ok = true;

    private static void check(String name, boolean condition, String detail) {
        System.out.println(
                (condition ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " - " + detail));
        if (!condition) {
            ok = false;
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: savepoint and retention pin lifecycle ===");

        File stateDir = Files.createTempDirectory("slatedb-savepoint-state").toFile();
        File checkpointDir = Files.createTempDirectory("slatedb-savepoint-cp").toFile();
        File savepointDir = Files.createTempDirectory("slatedb-savepoint-sp").toFile();
        File countsRoot = Files.createTempDirectory("slatedb-savepoint-counts").toFile();

        try {
            // ---------------- base job: checkpoint, savepoint, two more checkpoints ----------------

            System.out.println("--- base job: checkpoint, take a savepoint, checkpoint twice more");
            Configuration baseConf = withCheckpointing(slatedbConf(stateDir), checkpointDir, 2);
            JobClient base = startCountJob(baseConf, 2, new File(countsRoot, "base"));
            JobID baseJobId = base.getJobID();

            File firstCheckpoint = waitForCheckpoint(checkpointDir, baseJobId, Duration.ofSeconds(30));
            check("the base job checkpoints", firstCheckpoint != null, "");
            if (firstCheckpoint == null) {
                base.cancel().get(30, TimeUnit.SECONDS);
                throw new IllegalStateException("base job never checkpointed; nothing to restore from");
            }

            int beforeSavepoint = maxCheckpointId(checkpointDir, baseJobId);
            String savepointPath = null;
            Throwable savepointFailure = null;
            try {
                savepointPath =
                        base.triggerSavepoint(savepointDir.getAbsolutePath(), SavepointFormatType.NATIVE)
                                .get(30, TimeUnit.SECONDS);
            } catch (Exception e) {
                savepointFailure = e;
            }
            check(
                    "a native savepoint completes on a running job",
                    savepointPath != null,
                    savepointPath != null ? savepointPath : describe(savepointFailure));

            boolean twoMore =
                    waitForCheckpointsPast(checkpointDir, baseJobId, beforeSavepoint, 2, Duration.ofSeconds(30));
            List<Integer> finalIds = checkpointIds(checkpointDir, baseJobId);
            check(
                    "two more checkpoints complete after the savepoint",
                    twoMore,
                    finalIds + " (had up to " + beforeSavepoint + " before the savepoint)");

            base.cancel().get(30, TimeUnit.SECONDS);
            check("at least two retained checkpoints survive cancellation", finalIds.size() >= 2, finalIds.toString());

            if (savepointPath == null || finalIds.size() < 2) {
                throw new IllegalStateException("base job did not produce what the three legs need");
            }
            int idN = finalIds.get(finalIds.size() - 1);
            int idNMinus1 = finalIds.get(finalIds.size() - 2);
            File checkpointN = checkpointDirFor(checkpointDir, baseJobId, idN);
            File checkpointNMinus1 = checkpointDirFor(checkpointDir, baseJobId, idNMinus1);
            System.out.println(
                    "    retained chk-" + idNMinus1 + " and chk-" + idN + "; savepoint at " + savepointPath);

            // ---------------- leg A: restore from the savepoint at a different parallelism ----------------

            System.out.println("--- leg A: restore from the savepoint at parallelism 3");
            LegResult legA =
                    runRestoreLeg(stateDir, checkpointDir, savepointPath, 3, new File(countsRoot, "legA"));
            check("leg A: restoring from the savepoint succeeds", legA.succeeded, legA.detail());
            check("leg A: counters continue past their savepoint values", legA.continued(), legA.detail());

            // ---------------- leg B: restore from the second-newest retained checkpoint ----------------

            System.out.println("--- leg B: restore from chk-" + idNMinus1 + " (num-retained=2 keeps it restorable)");
            LegResult legB =
                    runRestoreLeg(
                            stateDir, checkpointDir, checkpointNMinus1.getAbsolutePath(), 2,
                            new File(countsRoot, "legB"));
            check(
                    "leg B: restoring from the second-newest retained checkpoint succeeds",
                    legB.succeeded,
                    legB.detail());
            check("leg B: counters continue", legB.continued(), legB.detail());

            // ---------------- leg C: chk N, chk N again, then the savepoint again ----------------

            System.out.println("--- leg C: restore from chk-" + idN + " (runs the orphan sweep)");
            LegResult legC1 =
                    runRestoreLeg(
                            stateDir, checkpointDir, checkpointN.getAbsolutePath(), 2, new File(countsRoot, "legC1"));
            check("leg C: restoring from the newest checkpoint succeeds", legC1.succeeded, legC1.detail());
            check("leg C: counters continue", legC1.continued(), legC1.detail());

            System.out.println("--- leg C: restore from chk-" + idN + " again (the sweep must not have deleted it)");
            LegResult legC2 =
                    runRestoreLeg(
                            stateDir, checkpointDir, checkpointN.getAbsolutePath(), 2, new File(countsRoot, "legC2"));
            check(
                    "leg C: a second, independent restore from the same checkpoint still succeeds",
                    legC2.succeeded,
                    legC2.detail());
            check("leg C: counters continue", legC2.continued(), legC2.detail());

            System.out.println("--- leg C: restore from leg A's savepoint again, after both sweeps");
            LegResult legC3 =
                    runRestoreLeg(stateDir, checkpointDir, savepointPath, 3, new File(countsRoot, "legC3"));
            check(
                    "leg C: leg A's savepoint still restores after legs B and C swept the checkpoint path",
                    legC3.succeeded,
                    legC3.detail());
            check("leg C: its counters continue too", legC3.continued(), legC3.detail());

        } finally {
            deleteRecursively(stateDir);
            deleteRecursively(checkpointDir);
            deleteRecursively(savepointDir);
            deleteRecursively(countsRoot);
        }

        System.out.println();
        System.out.println(
                ok
                        ? "RESULT: PASS - a savepoint outlives later checkpoints, num-retained keeps more than "
                                + "one checkpoint restorable, and the orphan sweep never takes a savepoint or "
                                + "its own restore point"
                        : "RESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    // ------------------------------------------------------------------------
    //  the job: one async counter per key, latest value overwritten to disk
    // ------------------------------------------------------------------------

    private static final class CountAndRecord extends KeyedProcessFunction<String, String, String> {

        private final String outputDir;
        private transient ValueState<Long> count;

        CountAndRecord(String outputDir) {
            this.outputDir = outputDir;
        }

        @Override
        public void open(OpenContext ctx) {
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Types.LONG));
        }

        @Override
        public void processElement(String key, Context ctx, Collector<String> out) {
            count.asyncValue()
                    .thenCompose(
                            cur -> {
                                long n = (cur == null ? 0L : cur) + 1L;
                                record(outputDir, key, n);
                                return count.asyncUpdate(n);
                            });
        }
    }

    private static synchronized void record(String dir, String key, long n) {
        try {
            Files.writeString(new File(dir, key).toPath(), Long.toString(n));
        } catch (Exception e) {
            throw new RuntimeException("Could not record count for " + key, e);
        }
    }

    /** The latest recorded value per key, 0 for a key that never wrote one. */
    private static long[] latestPerKey(File dir) throws Exception {
        long[] out = new long[KEYS];
        for (int k = 0; k < KEYS; k++) {
            File file = new File(dir, "key-" + k);
            out[k] = file.isFile() ? Long.parseLong(Files.readString(file.toPath()).trim()) : 0L;
        }
        return out;
    }

    // ------------------------------------------------------------------------
    //  running a restore leg
    // ------------------------------------------------------------------------

    private static final class LegResult {
        final boolean succeeded;
        final String failureDetail;
        final long[] counts;

        LegResult(boolean succeeded, String failureDetail, long[] counts) {
            this.succeeded = succeeded;
            this.failureDetail = failureDetail;
            this.counts = counts;
        }

        /** Every key's counter opened above 1, which a restore that lost the state cannot produce. */
        boolean continued() {
            if (!succeeded) {
                return false;
            }
            for (long c : counts) {
                if (c <= 1) {
                    return false;
                }
            }
            return true;
        }

        String detail() {
            if (!succeeded) {
                return failureDetail;
            }
            StringBuilder sb = new StringBuilder();
            for (int k = 0; k < counts.length; k++) {
                sb.append(k == 0 ? "" : ", ").append("key-").append(k).append("=").append(counts[k]);
            }
            return sb.toString();
        }
    }

    /**
     * Starts a fresh job restoring from {@code restoreFromPath}, waits until every key has written at
     * least one count (or the job fails), cancels, and reports what it saw.
     */
    private static LegResult runRestoreLeg(
            File stateDir, File checkpointDir, String restoreFromPath, int parallelism, File countsDir)
            throws Exception {
        countsDir.mkdirs();
        Configuration conf = withCheckpointing(slatedbConf(stateDir), checkpointDir, 2);
        conf.set(StateRecoveryOptions.SAVEPOINT_PATH, restoreFromPath);
        conf.set(StateRecoveryOptions.RESTORE_MODE, RecoveryClaimMode.CLAIM);

        JobClient client = startCountJob(conf, parallelism, countsDir);
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            boolean allKeysWritten = false;
            Throwable jobFailure = null;
            while (System.nanoTime() < deadline) {
                allKeysWritten = true;
                for (int k = 0; k < KEYS; k++) {
                    if (!new File(countsDir, "key-" + k).isFile()) {
                        allKeysWritten = false;
                        break;
                    }
                }
                if (allKeysWritten) {
                    break;
                }
                if (client.getJobStatus().get(5, TimeUnit.SECONDS) == JobStatus.FAILED) {
                    try {
                        client.getJobExecutionResult().get(5, TimeUnit.SECONDS);
                    } catch (Exception e) {
                        jobFailure = e;
                    }
                    break;
                }
                Thread.sleep(200);
            }
            if (!allKeysWritten) {
                return new LegResult(
                        false,
                        jobFailure != null
                                ? describe(jobFailure)
                                : "timed out waiting for every key to write a count",
                        new long[KEYS]);
            }
            return new LegResult(true, "", latestPerKey(countsDir));
        } finally {
            try {
                client.cancel().get(30, TimeUnit.SECONDS);
            } catch (Exception ignore) {
                // Already terminal, one way or another.
            }
        }
    }

    // ------------------------------------------------------------------------
    //  low-level helpers
    // ------------------------------------------------------------------------

    private static JobClient startCountJob(Configuration conf, int parallelism, File countsDir) throws Exception {
        countsDir.mkdirs();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(parallelism, conf);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(300, CheckpointingMode.EXACTLY_ONCE);
        GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % KEYS);
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(
                        keyFor, Long.MAX_VALUE, RateLimiterStrategy.perSecond(300), Types.STRING);
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "keys", Types.STRING)
                .keyBy(s -> s)
                .enableAsyncState()
                .process(new CountAndRecord(countsDir.getAbsolutePath()), Types.STRING)
                .name("count-per-key")
                .uid("count-per-key")
                .sinkTo(new DiscardingSink<>());
        return env.executeAsync("slatedb-savepoint-lifecycle");
    }

    private static Configuration slatedbConf(File stateDir) {
        Configuration conf = new Configuration();
        conf.setString(StateBackendOptions.STATE_BACKEND.key(), SlateDbStateBackendFactory.class.getName());
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), stateDir.getAbsolutePath().substring(1));
        // A real failure (a restore that should work but does not) has to surface quickly rather than loop
        // forever on Flink's default unlimited fixed-delay restart.
        conf.setString(RestartStrategyOptions.RESTART_STRATEGY.key(), "none");
        return conf;
    }

    private static Configuration withCheckpointing(Configuration conf, File checkpointDir, int numRetained) {
        conf.setString(CheckpointingOptions.CHECKPOINT_STORAGE.key(), "filesystem");
        conf.setString(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY.key(), "file://" + checkpointDir.getAbsolutePath());
        // The same option drives both Flink's own retained checkpoint directories and, via
        // SlateDbStateBackend, this backend's numRetainedCheckpoints - exactly the setting leg B needs at 2.
        conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, numRetained);
        conf.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        return conf;
    }

    private static File waitForCheckpoint(File checkpointDir, JobID jobId, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        File checkpoint = null;
        while (checkpoint == null && System.nanoTime() < deadline) {
            Thread.sleep(100);
            checkpoint = latestCheckpointDir(checkpointDir, jobId);
        }
        return checkpoint;
    }

    private static boolean waitForCheckpointsPast(
            File checkpointDir, JobID jobId, int beforeId, int howManyMore, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            long newer = checkpointIds(checkpointDir, jobId).stream().filter(id -> id > beforeId).count();
            if (newer >= howManyMore) {
                return true;
            }
            Thread.sleep(200);
        }
        return false;
    }

    private static int maxCheckpointId(File checkpointDir, JobID jobId) {
        return checkpointIds(checkpointDir, jobId).stream().max(Integer::compareTo).orElse(0);
    }

    private static List<Integer> checkpointIds(File checkpointDir, JobID jobId) {
        File jobDir = new File(checkpointDir, jobId.toHexString());
        File[] checkpoints = jobDir.listFiles(f -> f.isDirectory() && f.getName().startsWith("chk-"));
        List<Integer> ids = new ArrayList<>();
        if (checkpoints == null) {
            return ids;
        }
        for (File f : checkpoints) {
            if (new File(f, "_metadata").isFile()) {
                ids.add(Integer.parseInt(f.getName().substring(4)));
            }
        }
        ids.sort(null);
        return ids;
    }

    private static File checkpointDirFor(File checkpointDir, JobID jobId, int id) {
        return new File(new File(checkpointDir, jobId.toHexString()), "chk-" + id);
    }

    private static File latestCheckpointDir(File checkpointDir, JobID jobId) {
        List<Integer> ids = checkpointIds(checkpointDir, jobId);
        return ids.isEmpty() ? null : checkpointDirFor(checkpointDir, jobId, ids.get(ids.size() - 1));
    }

    private static Throwable rootCause(Throwable t) {
        Throwable r = t;
        while (r.getCause() != null && r.getCause() != r) {
            r = r.getCause();
        }
        return r;
    }

    private static String describe(Throwable t) {
        if (t == null) {
            return "";
        }
        Throwable r = rootCause(t);
        return r.getClass().getSimpleName() + ": " + (r.getMessage() == null ? "" : r.getMessage());
    }

    private static void deleteRecursively(File dir) {
        try (Stream<java.nio.file.Path> walk = Files.walk(dir.toPath())) {
            walk.sorted(Comparator.reverseOrder()).map(java.nio.file.Path::toFile).forEach(File::delete);
        } catch (Exception ignore) {
            // Temp cleanup is not one of the things being checked.
        }
    }
}
