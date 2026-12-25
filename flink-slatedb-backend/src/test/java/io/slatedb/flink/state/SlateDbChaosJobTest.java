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
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.Collector;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * COVERAGE-GAP-PLAN.md Phase 5: exactly-once keyed state under failures that keep coming, where
 * {@link SlateDbFailoverJobTest} fails once. Ports the idea of Cobble's {@code
 * CobbleKeyedStateCheckpointingITTest} (repeated failures gated on a completed checkpoint, an
 * exactly-once count assertion across every recovery) to this module's own conventions - a plain
 * {@code main()} on {@code createLocalEnvironment}, not a JUnit test on {@code
 * MiniClusterWithClientResource}, and the v2 async state API, not {@code ListCheckpointed}.
 *
 * <p>Two legs, each its own job:
 *
 * <ul>
 *   <li>{@code mainLoop()}: P=4, three induced failures from subtask 0, each gated on that
 *       attempt's own first checkpoint having completed ({@link CheckpointListener}), so the first
 *       lands shortly after the job's first checkpoint and the other two land mid-stream on later
 *       attempts. A bounded, evenly-keyed source, so every key's exact expected count is known in
 *       advance; any lost or doubled update fails the check with the offending key and both counts.
 *   <li>{@code openFailureLoop()}: a smaller job where attempt 0 fails once mid-stream (to leave a
 *       checkpoint behind), then attempt 1 - the first restore - fails inside {@code open()} itself,
 *       before it processes anything. Attempt 2 must still recover cleanly and reach the exact count,
 *       proving a restore that dies mid-restore is itself restored from rather than wedging the job.
 * </ul>
 *
 * <pre>
 * mvn -q test-compile
 * java --enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native \
 *      -cp "target/classes:target/test-classes:$(cat cp.txt)" \
 *      io.slatedb.flink.state.SlateDbChaosJobTest
 * </pre>
 */
public class SlateDbChaosJobTest {

    private static boolean ok = true;

    private static void check(String name, boolean cond, String detail) {
        System.out.println(
                (cond ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " - " + detail));
        if (!cond) {
            ok = false;
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: repeated-failure checkpointing chaos ===");

        mainLoop();
        openFailureLoop();

        System.out.println(
                ok
                        ? "\nRESULT: PASS - exactly-once counts held across every induced failure"
                        : "\nRESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    // ------------------------------------------------------------------------
    //  leg 1: three mid-stream failures, each gated on a completed checkpoint
    // ------------------------------------------------------------------------

    private static final int KEYS = 8;
    // 1,600 at 300/s is ~5.3s of emission - enough for each of the three pre-restart attempts to
    // survive past its own first checkpoint (300ms) before failing, plus >=3 checkpoint intervals of
    // records left over for the final, surviving attempt.
    private static final long TOTAL_RECORDS = 1_600;
    private static final long PER_KEY_EXPECTED = TOTAL_RECORDS / KEYS;

    private static void mainLoop() throws Exception {
        System.out.println("\n-- three induced failures across restarts --");

        File stateDir = Files.createTempDirectory("slatedb-chaos-state").toFile();
        File checkpointDir = Files.createTempDirectory("slatedb-chaos-cp").toFile();
        File counts = Files.createTempDirectory("slatedb-chaos-counts").toFile();
        System.out.println("SlateDB state: " + stateDir);

        Configuration conf = new Configuration();
        conf.setString(StateBackendOptions.STATE_BACKEND.key(), SlateDbStateBackendFactory.class.getName());
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), stateDir.getAbsolutePath().substring(1));
        conf.setString(CheckpointingOptions.CHECKPOINT_STORAGE.key(), "filesystem");
        conf.setString(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY.key(), "file://" + checkpointDir.getAbsolutePath());
        conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 5);
        conf.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        conf.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        conf.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 6);
        conf.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(500));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(4, conf);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(300, CheckpointingMode.EXACTLY_ONCE);

        GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % KEYS);
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(
                        keyFor, TOTAL_RECORDS, RateLimiterStrategy.perSecond(300), Types.STRING);

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "keys", Types.STRING)
                .keyBy(s -> s)
                .enableAsyncState()
                .process(new CountWithMidStreamFailures(counts.getAbsolutePath()), Types.STRING)
                .name("count-with-failures")
                .uid("count-with-failures")
                .sinkTo(new DiscardingSink<>());

        JobClient client = env.executeAsync("slatedb-chaos-main");
        client.getJobExecutionResult().get(150, TimeUnit.SECONDS);

        check(
                "all three induced failures fired",
                CountWithMidStreamFailures.FAILURES.get() == 3,
                CountWithMidStreamFailures.FAILURES.get() + " of 3");

        String detail = "";
        boolean allExact = true;
        for (int k = 0; k < KEYS; k++) {
            String key = "key-" + k;
            long seen = lastCount(counts, key);
            if (seen != PER_KEY_EXPECTED) {
                allExact = false;
                detail +=
                        key + ": expected " + PER_KEY_EXPECTED + ", got " + seen + " ("
                                + (seen < PER_KEY_EXPECTED ? "lost" : "doubled")
                                + " update(s)) ";
            }
        }
        check(
                "every key's final count is exactly its expected record count across all recoveries",
                allExact,
                detail.isEmpty() ? KEYS + " keys, each exactly " + PER_KEY_EXPECTED : detail);
    }

    /**
     * Counts per key; fails once per attempt from subtask 0, but only after that attempt's own
     * first checkpoint has completed, and only while fewer than 3 failures have fired in total. The
     * first firing lands shortly after the job's first checkpoint (attempt 0); the second and third
     * land mid-stream on the attempts that follow, since each restart resets {@code
     * checkpointCompleted}/{@code failedThisAttempt} but not the shared, static failure count.
     */
    private static final class CountWithMidStreamFailures extends KeyedProcessFunction<String, String, String>
            implements CheckpointListener {
        static final AtomicInteger FAILURES = new AtomicInteger();
        private static final int MAX_FAILURES = 3;

        private final String outputDir;
        private transient ValueState<Long> count;
        private transient int subtask;
        private transient boolean checkpointCompleted;
        private transient boolean failedThisAttempt;

        CountWithMidStreamFailures(String outputDir) {
            this.outputDir = outputDir;
        }

        @Override
        public void open(OpenContext ctx) {
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Types.LONG));
            subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            checkpointCompleted = true;
        }

        @Override
        public void processElement(String value, Context context, Collector<String> out) {
            if (subtask == 0
                    && checkpointCompleted
                    && !failedThisAttempt
                    && FAILURES.get() < MAX_FAILURES) {
                failedThisAttempt = true;
                int n = FAILURES.incrementAndGet();
                if (n <= MAX_FAILURES) {
                    throw new RuntimeException(
                            "induced mid-stream failure " + n + " of " + MAX_FAILURES);
                }
            }
            count.asyncValue()
                    .thenAccept(
                            current -> {
                                long next = current == null ? 1L : current + 1;
                                count.asyncUpdate(next);
                                append(outputDir, context.getCurrentKey(), next);
                            });
            out.collect(value);
        }
    }

    // ------------------------------------------------------------------------
    //  leg 2: attempt 0 fails mid-stream, attempt 1 (the restore) fails inside open()
    // ------------------------------------------------------------------------

    private static final int OPEN_LEG_KEYS = 4;
    // 800 at 300/s is ~2.7s of emission: attempt 0 only needs to survive to its first checkpoint
    // (~300ms) before failing, attempt 1 fails inside open() before consuming any records, and
    // attempt 2 gets the rest to reach its exact count.
    private static final long OPEN_LEG_TOTAL_RECORDS = 800;
    private static final long OPEN_LEG_PER_KEY_EXPECTED = OPEN_LEG_TOTAL_RECORDS / OPEN_LEG_KEYS;

    private static void openFailureLoop() throws Exception {
        System.out.println("\n-- a restore that dies mid-restore is itself restored from --");

        File stateDir = Files.createTempDirectory("slatedb-chaos-open-state").toFile();
        File checkpointDir = Files.createTempDirectory("slatedb-chaos-open-cp").toFile();
        File counts = Files.createTempDirectory("slatedb-chaos-open-counts").toFile();
        System.out.println("SlateDB state: " + stateDir);

        Configuration conf = new Configuration();
        conf.setString(StateBackendOptions.STATE_BACKEND.key(), SlateDbStateBackendFactory.class.getName());
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), stateDir.getAbsolutePath().substring(1));
        conf.setString(CheckpointingOptions.CHECKPOINT_STORAGE.key(), "filesystem");
        conf.setString(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY.key(), "file://" + checkpointDir.getAbsolutePath());
        conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 5);
        conf.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        conf.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        conf.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 4);
        conf.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofMillis(500));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(2, conf);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(300, CheckpointingMode.EXACTLY_ONCE);

        GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % OPEN_LEG_KEYS);
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(
                        keyFor, OPEN_LEG_TOTAL_RECORDS, RateLimiterStrategy.perSecond(300), Types.STRING);

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "keys", Types.STRING)
                .keyBy(s -> s)
                .enableAsyncState()
                .process(new CountThenFailInOpen(counts.getAbsolutePath()), Types.STRING)
                .name("count-then-fail-in-open")
                .uid("count-then-fail-in-open")
                .sinkTo(new DiscardingSink<>());

        JobClient client = env.executeAsync("slatedb-chaos-open");
        client.getJobExecutionResult().get(90, TimeUnit.SECONDS);

        check(
                "attempt 0 failed mid-stream exactly once",
                CountThenFailInOpen.MID_STREAM_FAILURES.get() == 1,
                CountThenFailInOpen.MID_STREAM_FAILURES.get() + " mid-stream failure(s)");
        check(
                "attempt 1 failed inside open() exactly once",
                CountThenFailInOpen.OPEN_FAILED.get(),
                CountThenFailInOpen.OPEN_FAILED.get() ? "failed as expected" : "never threw from open()");

        String detail = "";
        boolean allExact = true;
        for (int k = 0; k < OPEN_LEG_KEYS; k++) {
            String key = "key-" + k;
            long seen = lastCount(counts, key);
            if (seen != OPEN_LEG_PER_KEY_EXPECTED) {
                allExact = false;
                detail +=
                        key + ": expected " + OPEN_LEG_PER_KEY_EXPECTED + ", got " + seen + " ";
            }
        }
        check(
                "every key's final count is exact after the restore-that-died-mid-restore recovered",
                allExact,
                detail.isEmpty() ? OPEN_LEG_KEYS + " keys, each exactly " + OPEN_LEG_PER_KEY_EXPECTED : detail);
    }

    /**
     * Attempt 0 (subtask 0 only) fails once mid-stream, the same gated-on-checkpoint-complete
     * mechanism as {@link CountWithMidStreamFailures} but capped at one failure - just enough to
     * leave a checkpoint behind for attempt 1 to restore from. Attempt 1 fails inside {@code open()}
     * itself, before touching any state, checked via {@code getAttemptNumber() == 1} rather than a
     * count, since this must fire on the specific attempt that is doing the restore, not merely the
     * next one chronologically.
     */
    private static final class CountThenFailInOpen extends KeyedProcessFunction<String, String, String>
            implements CheckpointListener {
        static final AtomicInteger MID_STREAM_FAILURES = new AtomicInteger();
        static final AtomicBoolean OPEN_FAILED = new AtomicBoolean();

        private final String outputDir;
        private transient ValueState<Long> count;
        private transient int subtask;
        private transient boolean checkpointCompleted;
        private transient boolean failedThisAttempt;

        CountThenFailInOpen(String outputDir) {
            this.outputDir = outputDir;
        }

        @Override
        public void open(OpenContext ctx) {
            subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
            if (subtask == 0
                    && getRuntimeContext().getTaskInfo().getAttemptNumber() == 1
                    && OPEN_FAILED.compareAndSet(false, true)) {
                throw new RuntimeException(
                        "induced failure inside open(), attempt 1 (restoring from attempt 0's checkpoint)");
            }
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Types.LONG));
        }

        @Override
        public void notifyCheckpointComplete(long checkpointId) {
            checkpointCompleted = true;
        }

        @Override
        public void processElement(String value, Context context, Collector<String> out) {
            if (subtask == 0
                    && checkpointCompleted
                    && !failedThisAttempt
                    && MID_STREAM_FAILURES.compareAndSet(0, 1)) {
                failedThisAttempt = true;
                throw new RuntimeException(
                        "induced mid-stream failure on attempt 0, to leave a checkpoint for attempt 1 to"
                                + " die restoring from");
            }
            count.asyncValue()
                    .thenAccept(
                            current -> {
                                long next = current == null ? 1L : current + 1;
                                count.asyncUpdate(next);
                                append(outputDir, context.getCurrentKey(), next);
                            });
            out.collect(value);
        }
    }

    // ------------------------------------------------------------------------
    //  shared helpers
    // ------------------------------------------------------------------------

    private static void append(String dir, String key, long value) {
        try {
            Files.writeString(
                    new File(dir, key + ".txt").toPath(),
                    value + "\n",
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /** The last (highest-appended) count observed for a key, or 0 if it was never written. */
    private static long lastCount(File dir, String key) throws Exception {
        File file = new File(dir, key + ".txt");
        if (!file.isFile()) {
            return 0;
        }
        List<String> lines = Files.readAllLines(file.toPath());
        for (int i = lines.size() - 1; i >= 0; i--) {
            String line = lines.get(i).trim();
            if (!line.isEmpty()) {
                return Long.parseLong(line);
            }
        }
        return 0;
    }
}
