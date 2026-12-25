package io.slatedb.flink.state;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.state.v2.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.Collector;

import java.io.File;
import java.io.PrintStream;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Comparator;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * COVERAGE-GAP-PLAN.md Phase 4, item 5: a small, DataStream-only repro for the retained-checkpoint
 * SST race {@link io.slatedb.flink.state.sql.SlateDbSqlRestoreTest}'s javadoc documents (leg 3's
 * restore there sometimes fails because an SST belonging to leg 2's own, already-cancelled job is
 * missing from the object store - "Object at location .../{@code <job-id>}/op-.../{@code
 * <subtask>}/g0/compacted/{@code <sst>}.sst not found"). That test needs a SQL planner and three
 * named legs to hit it; this one needs neither - just a loop of run-checkpoint-cancel-restore,
 * small enough to force at least one real compaction per iteration via the
 * {@code state.backend.slatedb.settings.l0_sst_size_bytes} passthrough (the same idiom
 * COVERAGE-GAP-PLAN.md Phase 2's case 26 uses in {@code SlateDbValueStateSemanticsTest}).
 *
 * <p>Each iteration restores from the previous iteration's retained checkpoint (iteration 0 starts
 * fresh), writes enough padded values to force a flush and a compaction, waits for its own
 * checkpoint to land, and cancels. The next iteration's restore is the check: if the race has
 * triggered, that restore throws with the SST-not-found error from
 * {@code SlateDbResource.copyNonBaseSources}/{@code copySlice} instead of starting cleanly.
 *
 * <p>This reproduces a known, currently unfixed backend bug (a race in cleanup-on-close or
 * compaction that does not fully protect the most recently retained checkpoint's SSTs once the job
 * that produced them is gone - see {@code SlateDbResource.sweepOrphanedCheckpoints}'s own javadoc
 * for the pin this backend does keep, and the hypothesis for why it is not enough). It is expected
 * to fail intermittently until that is fixed; {@code run-tests.sh} retries it once for the same
 * reason it retries {@code SlateDbSqlRestoreTest}.
 *
 * <pre>
 * mvn -q test-compile
 * java --enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native \
 *      -cp "target/classes:target/test-classes:$(cat cp.txt)" \
 *      io.slatedb.flink.state.SlateDbRetainedCheckpointRaceTest
 * </pre>
 */
public class SlateDbRetainedCheckpointRaceTest {

    private static final int ITERATIONS = 30;
    // 2, then 4, then 1: the 4-into-1 leg is the one that runs a multi-source scan-copy merge
    // (SlateDbSqlRestoreTest's leg 3 shape) instead of a single-source clone, so cycling through
    // all three keeps hitting the merge path instead of only ever cloning from one source.
    private static final int[] PARALLELISM_CYCLE = {2, 4, 1};
    private static final long ROWS_PER_ITERATION = 800;
    private static final int KEYS_PER_ITERATION = 200;

    /**
     * Highest Flink checkpoint id {@code PadAndCount.notifyCheckpointComplete} has seen confirmed
     * complete for the job currently running, -1 before the first one. Reset per iteration in {@link
     * #runIteration}, read by that same method's wait loop: the authoritative signal that a
     * checkpoint is safe to restore from, in place of racing a filesystem scan against a job that is
     * still writing the checkpoint it is looking for.
     */
    private static final AtomicLong LAST_CONFIRMED_CHECKPOINT = new AtomicLong(-1);

    private static boolean ok = true;

    private static void check(String name, boolean cond, String detail) {
        System.out.println(
                (cond ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " - " + detail));
        if (!cond) {
            ok = false;
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: retained-checkpoint SST race (10 iterations) ===");

        File stateDir = Files.createTempDirectory("slatedb-cp-race-state").toFile();
        File checkpointDir = Files.createTempDirectory("slatedb-cp-race-cp").toFile();
        System.out.println("SlateDB state: " + stateDir);
        System.out.println("Checkpoints:   " + checkpointDir);

        File checkpoint = null;
        int completedIterations = 0;
        Exception failure = null;
        try {
            for (int i = 0; i < ITERATIONS; i++) {
                String label = "iteration " + i + (checkpoint == null ? " (fresh)" : " (restore)");
                System.out.println("--- " + label);
                try {
                    checkpoint = runIteration(label, stateDir, checkpointDir, checkpoint, i);
                    completedIterations++;
                } catch (Exception e) {
                    failure = e;
                    dumpDiagnostics(stateDir, checkpointDir, checkpoint, e);
                    break;
                }
                // Each iteration tears down its own MiniCluster (a fresh createLocalEnvironment per
                // call, matching SlateDbSqlRestoreTest's per-leg pattern). That teardown is not
                // instantaneous; starting the next one immediately raced it often enough in practice
                // to throw "MiniCluster is not yet running or has already been shut down" - a test
                // harness issue, not the backend race this test exists to catch. A short settle delay
                // between iterations, the same idea as run-tests.sh's own pause between JVM launches
                // for native-library load timing.
                Thread.sleep(1_000);
            }
        } finally {
            deleteRecursively(stateDir);
            deleteRecursively(checkpointDir);
        }

        check(
                "all " + ITERATIONS + " run-checkpoint-cancel-restore iterations completed cleanly",
                failure == null,
                failure == null
                        ? completedIterations + " iterations"
                        : completedIterations
                                + " of "
                                + ITERATIONS
                                + " completed before iteration "
                                + completedIterations
                                + " failed: "
                                + failure);

        System.out.println();
        System.out.println(
                ok
                        ? "\nRESULT: PASS - " + ITERATIONS + " retained-checkpoint restores in a row, no race hit"
                        : "\nRESULT: FAIL - the retained-checkpoint SST race reproduced (see diagnostics above)");
        if (!ok) {
            System.exit(1);
        }
    }

    /**
     * Restores from {@code restoreFrom} if set, writes enough padded values to force a compaction,
     * waits for a checkpoint, cancels, and returns the checkpoint this iteration left behind. The
     * restore itself (via {@code StateRecoveryOptions.SAVEPOINT_PATH}) is where the race, if it
     * triggers, throws - it happens inside {@code env.executeAsync}/job submission, before this
     * method's own try/catch even gets to the run loop below.
     *
     * <p>Parallelism cycles 2, 4, 1 by {@code iteration} ({@link #PARALLELISM_CYCLE}): a restore into
     * parallelism 1 from a parallelism-4 checkpoint is the one shape that runs a multi-source
     * scan-copy merge instead of a single-source clone, so cycling through all three keeps that path
     * exercised every third iteration instead of never.
     */
    private static File runIteration(
            String label, File stateDir, File checkpointDir, File restoreFrom, int iteration)
            throws Exception {
        int parallelism = PARALLELISM_CYCLE[iteration % PARALLELISM_CYCLE.length];
        Configuration conf = new Configuration();
        conf.setString(StateBackendOptions.STATE_BACKEND.key(), SlateDbStateBackendFactory.class.getName());
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), stateDir.getAbsolutePath().substring(1));
        conf.setString(CheckpointingOptions.CHECKPOINT_STORAGE.key(), "filesystem");
        conf.setString(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY.key(), "file://" + checkpointDir.getAbsolutePath());
        conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 3);
        conf.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        // Smallest state that still compacts (COVERAGE-GAP-PLAN.md Phase 2 case 26's idiom): a low
        // L0 threshold, so a few hundred KB of distinct-keyed writes forces real flushes and at
        // least one compaction per iteration, rather than everything fitting in one memtable.
        conf.setString(SlateDbOptions.SETTINGS_PREFIX + "l0_sst_size_bytes", "65536");
        if (restoreFrom != null) {
            conf.set(StateRecoveryOptions.SAVEPOINT_PATH, restoreFrom.getAbsolutePath());
            // CLAIM: this backend answers false to supportsNoClaimRestoreMode (TEST-PLAN.md §3 rule 8).
            conf.set(StateRecoveryOptions.RESTORE_MODE, RecoveryClaimMode.CLAIM);
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(parallelism, conf);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        // 500ms, matching SlateDbSqlRestoreTest: fast enough for a checkpoint to land well within
        // this test's own wait loop, slow enough not to race the bounded source's own completion
        // (a tighter interval on a small, fast source raced task teardown often enough to throw
        // "TaskManager received a checkpoint request for unknown task" and tear the MiniCluster
        // down before this method's own cancel() ever ran).
        env.enableCheckpointing(500, CheckpointingMode.EXACTLY_ONCE);

        // Every row a distinct key within this iteration (padded ~1000 bytes each), so restarting
        // never revisits a key from an earlier iteration - each iteration's writes are its own,
        // independently forcing a flush/compaction, closer to "many hot keys" than "one key
        // repeatedly updated".
        String padding = "x".repeat(1000);
        GeneratorFunction<Long, String> keyFor = id -> "iter-" + iteration + "-key-" + (id % KEYS_PER_ITERATION);
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(
                        keyFor, ROWS_PER_ITERATION, RateLimiterStrategy.perSecond(400), Types.STRING);

        // Reset before submission: a stale confirmation left over from a previous iteration's job
        // would let the wait loop below fall through immediately, before this iteration's own job
        // has checkpointed anything at all.
        LAST_CONFIRMED_CHECKPOINT.set(-1);

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "keys", Types.STRING)
                .keyBy(s -> s)
                .enableAsyncState()
                .process(new PadAndCount(padding), Types.STRING)
                .name("pad-and-count")
                .uid("pad-and-count")
                .sinkTo(new DiscardingSink<>());

        JobClient client = env.executeAsync(label);
        JobIdHolder jobId = new JobIdHolder(client.getJobID());

        // This loop only decides when it is safe to cancel, gated on notifyCheckpointComplete
        // (LAST_CONFIRMED_CHECKPOINT) - the same signal the JobManager itself uses to decide a
        // checkpoint is durable - rather than a filesystem scan racing a job that is still writing
        // the very checkpoint directory this loop was scanning for. That scan-based version of this
        // loop intermittently threw "no checkpoint landed before cancellation" even though a
        // checkpoint really had completed; the scan just was not reliably seeing it yet. This loop
        // does NOT keep whichever checkpoint id it happened to see confirmed first - a still-running
        // job keeps checkpointing while cancellation is in flight, which can prune an early one out
        // of MAX_RETAINED_CHECKPOINTS before this method ever uses it. What matters here is only that
        // SOME checkpoint is confirmed, so cancellation is safe; the rescan below (after cancellation)
        // is what finds the one RETAIN_ON_CANCELLATION actually left behind.
        // Generous rather than tight (SlateDbSqlRestoreTest's own phrase for its own last, most
        // loaded leg): later iterations restore more accumulated checkpoint history and have been
        // observed to take longer to get their first checkpoint moving than iteration 0.
        long deadline = System.nanoTime() + Duration.ofSeconds(90).toNanos();
        try {
            while (System.nanoTime() < deadline) {
                boolean terminal;
                try {
                    terminal = client.getJobStatus().get().isGloballyTerminalState();
                } catch (IllegalStateException e) {
                    // The MiniCluster tore itself down between this poll and the last (a fast,
                    // bounded source can reach a terminal state and shut its cluster down before
                    // this loop's next iteration checks) - not this test's target race, just the
                    // job finishing on its own; stop polling and let the checkpoint rescan below
                    // (against files on disk, not the cluster) decide what actually landed.
                    break;
                }
                if (terminal) {
                    // The bounded source can finish before a checkpoint interval lands; that is not
                    // this test's concern, only whether a checkpoint DID land in time to restore from.
                    break;
                }
                if (LAST_CONFIRMED_CHECKPOINT.get() >= 0) {
                    break;
                }
                Thread.sleep(50);
            }
        } finally {
            try {
                client.cancel().get(30, java.util.concurrent.TimeUnit.SECONDS);
            } catch (Exception e) {
                // Already terminal (bounded source finished) or cancellation raced a natural
                // completion - either way, nothing more to do here.
            }
        }

        // The retained checkpoint, scanned for only now that cancellation has actually completed.
        File checkpoint = null;
        long grace = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (checkpoint == null && System.nanoTime() < grace) {
            checkpoint = findLatestCheckpoint(checkpointDir, jobId.id);
            if (checkpoint == null) {
                Thread.sleep(100);
            }
        }
        if (checkpoint == null) {
            throw new IllegalStateException(
                    label
                            + ": no checkpoint landed before cancellation (listener confirmed="
                            + (LAST_CONFIRMED_CHECKPOINT.get() >= 0)
                            + ")");
        }
        System.out.println(
                "    checkpoint: "
                        + checkpoint.getName()
                        + " (job "
                        + jobId.id
                        + ", parallelism "
                        + parallelism
                        + ")");
        return checkpoint;
    }

    /** Just a named holder so the lambda-unfriendly {@code JobID} reads clearly at the call site. */
    private static final class JobIdHolder {
        final org.apache.flink.api.common.JobID id;

        JobIdHolder(org.apache.flink.api.common.JobID id) {
            this.id = id;
        }
    }

    /**
     * Writes a padded value per key, so a modest row count still produces a few hundred KB - enough
     * to cross the lowered {@code l0_sst_size_bytes} threshold several times over.
     *
     * <p>Also the {@link CheckpointListener} for the job: every parallel instance gets the same
     * job-wide completed checkpoint id, so a plain running max into {@link #LAST_CONFIRMED_CHECKPOINT}
     * is enough - there is no per-subtask id to reconcile.
     */
    private static final class PadAndCount extends KeyedProcessFunction<String, String, String>
            implements CheckpointListener {
        private final String padding;
        private transient ValueState<String> value;

        PadAndCount(String padding) {
            this.padding = padding;
        }

        @Override
        public void open(OpenContext ctx) {
            value = getRuntimeContext().getState(new ValueStateDescriptor<>("v", Types.STRING));
        }

        @Override
        public void processElement(String key, Context ctx, Collector<String> out) {
            value.asyncUpdate(padding + key);
            out.collect(key);
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            LAST_CONFIRMED_CHECKPOINT.getAndUpdate(seen -> Math.max(seen, checkpointId));
        }
    }

    // ------------------------------------------------------------------------
    //  checkpoint plumbing and diagnostics
    // ------------------------------------------------------------------------

    /** The highest-numbered {@code chk-N} directory holding a {@code _metadata} file for this job. */
    private static File findLatestCheckpoint(File checkpointDir, org.apache.flink.api.common.JobID jobId) {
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

    /**
     * On failure: a recursive listing of the SlateDB state root (every {@code op-.../subtask/gN}
     * generation directory, whatever the race left behind) and a byte-length-only summary of the
     * failing checkpoint's {@code _metadata} - a full manifest dump is SlateDB's own internal format,
     * not something this module already has a reader for, so this stays a best-effort diagnostic
     * aid for a human rather than another assertion.
     */
    private static void dumpDiagnostics(
            File stateDir, File checkpointDir, File lastGoodCheckpoint, Exception failure) {
        PrintStream out = System.out;
        out.println();
        out.println("!!! iteration failed - diagnostics follow !!!");
        out.println("Failure: " + failure);
        failure.printStackTrace(out);

        out.println();
        out.println("Recursive listing of the state root (" + stateDir + "):");
        try (Stream<java.nio.file.Path> walk = Files.walk(stateDir.toPath())) {
            walk.sorted()
                    .forEach(
                            p -> {
                                File f = p.toFile();
                                out.println(
                                        "  " + p + (f.isFile() ? " (" + f.length() + " bytes)" : "/"));
                            });
        } catch (Exception e) {
            out.println("  (failed to list: " + e + ")");
        }

        if (lastGoodCheckpoint != null) {
            File metadata = new File(lastGoodCheckpoint, "_metadata");
            out.println();
            out.println(
                    "Last known-good checkpoint before the failing restore: "
                            + lastGoodCheckpoint
                            + " (_metadata "
                            + (metadata.isFile() ? metadata.length() + " bytes" : "missing")
                            + ")");
        }
        out.println("!!! end diagnostics !!!");
        out.println();
    }

    private static void deleteRecursively(File dir) {
        try (Stream<java.nio.file.Path> walk = Files.walk(dir.toPath())) {
            walk.sorted(Comparator.reverseOrder()).map(java.nio.file.Path::toFile).forEach(File::delete);
        } catch (Exception ignore) {
            // Temp cleanup is not one of the things being checked.
        }
    }
}
