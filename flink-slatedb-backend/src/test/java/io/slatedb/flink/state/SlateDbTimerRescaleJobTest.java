package io.slatedb.flink.state;

import org.apache.flink.api.common.JobID;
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
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.streaming.api.TimeDomain;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.Collector;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Comparator;
import java.util.stream.Stream;

/**
 * COVERAGE-GAP-PLAN.md Phase 7: a Flink timer registered before a restore has to fire exactly once
 * afterward, on whichever subtask now owns its key - the V2 base test only covers the timer
 * priority queue in isolation, never through an actual restore-at-different-parallelism. This
 * backend keeps timers in a heap priority queue (see {@code SlateDbKeyedStateBackend}'s
 * {@code HeapPriorityQueueSetFactory} usage, `state.backend.slatedb.timers.heap`), which Flink
 * snapshots into the same keyed-state handle as everything else; nothing here is SlateDB-specific
 * data, so a lost or doubled timer would point at the handle-splitting/merging path rather than at
 * this backend's own serialization.
 *
 * <p>One key-scoped event-time timer and one processing-time timer per key, both registered against
 * a fixed target computed once at job start ({@code TIMER_OFFSET_MS} past then) - registering the
 * same (key, timestamp) pair on every record is harmless, Flink's own timer set de-duplicates by
 * (key, namespace, timestamp), so no per-key "already registered" guard is needed. Event time here
 * tracks the wall clock too ({@code forMonotonousTimestamps()} with a wall-clock timestamp
 * assigner), so both timer kinds are driven by the same clock through different Flink mechanisms -
 * simpler to reason about than deriving event time from the generated records themselves.
 *
 * <p>Leg 1 (parallelism 2) runs only long enough to checkpoint and let every key register both
 * timers - {@code TIMER_OFFSET_MS} is comfortably longer than that, so nothing fires before the
 * cancel. Leg 2 restores at parallelism 4 (a genuine rescale, the same mechanism
 * {@link SlateDbRescaleJobTest} proves for keyed state) and runs well past the target, so the
 * source's continuing wall-clock-timestamped records push the watermark past the event-time target
 * and the wall clock itself passes the processing-time target. Each firing appends to its own
 * per-(key, time domain) file; a lost timer (heap timer state not carried across the rescale) shows
 * up as a missing file, a doubled one (fired in both legs, or twice after the restore) as more than
 * one line in it.
 *
 * <pre>
 * mvn -q test-compile
 * java --enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native \
 *      -cp "target/classes:target/test-classes:$(cat cp.txt)" \
 *      io.slatedb.flink.state.SlateDbTimerRescaleJobTest
 * </pre>
 */
public class SlateDbTimerRescaleJobTest {

    private static boolean ok = true;

    private static void check(String name, boolean cond, String detail) {
        System.out.println(
                (cond ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " - " + detail));
        if (!cond) {
            ok = false;
        }
    }

    private static final int KEYS = 6;
    private static final int PARALLELISM_1 = 2;
    private static final int PARALLELISM_2 = 4;

    /**
     * How far past job start both timer targets sit. Leg 1's own run has to stay under this, and
     * the time to its first checkpoint is not fixed - MiniCluster startup jitter pushed it past
     * 3,500ms at least once during this file's own soak test. 10,000ms leaves real margin above
     * that.
     */
    private static final long TIMER_OFFSET_MS = 10_000;

    /** Leg 1: just long enough to checkpoint and register every key's timers. */
    private static final long LEG1_EXTRA_RUN_MS = 1_500;

    /** Leg 2: comfortably past TIMER_OFFSET_MS from leg 1's start, so both timer kinds fire. */
    private static final long LEG2_RUN_MS = 12_000;

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: timers through a restore and a rescale ===");

        File stateDir = Files.createTempDirectory("slatedb-timer-state").toFile();
        File checkpointDir = Files.createTempDirectory("slatedb-timer-cp").toFile();
        File firedDir = Files.createTempDirectory("slatedb-timer-fired").toFile();
        System.out.println("SlateDB state: " + stateDir);

        try {
            long target = System.currentTimeMillis() + TIMER_OFFSET_MS;

            System.out.println("--- leg 1: parallelism " + PARALLELISM_1 + " (fresh)");
            JobID leg1 =
                    runLeg(stateDir, checkpointDir, firedDir, null, PARALLELISM_1, target, LEG1_EXTRA_RUN_MS);
            File checkpoint = findLatestCheckpoint(checkpointDir, leg1);
            if (checkpoint == null) {
                throw new IllegalStateException("no checkpoint from leg 1");
            }
            check(
                    "no timers fired during leg 1 (target still in the future)",
                    countFiredLines(firedDir) == 0,
                    countFiredLines(firedDir) + " firing(s) already recorded");

            System.out.println(
                    "--- leg 2: parallelism " + PARALLELISM_2 + " restoring from " + checkpoint.getName());
            runLeg(
                    stateDir,
                    checkpointDir,
                    firedDir,
                    checkpoint.getAbsolutePath(),
                    PARALLELISM_2,
                    target,
                    LEG2_RUN_MS);

            for (int k = 0; k < KEYS; k++) {
                String key = "key-" + k;
                for (String domain : new String[] {"event", "processing"}) {
                    long lines = countLines(firedFile(firedDir, key, domain));
                    check(
                            key + " " + domain + "-time timer fired exactly once",
                            lines == 1,
                            lines + " firing(s)");
                }
            }
        } finally {
            deleteRecursively(stateDir);
            deleteRecursively(checkpointDir);
            deleteRecursively(firedDir);
        }

        System.out.println();
        System.out.println(
                ok
                        ? "\nRESULT: PASS - every event-time and processing-time timer fired exactly once"
                        : "\nRESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    private static JobID runLeg(
            File stateDir,
            File checkpointDir,
            File firedDir,
            String restorePath,
            int parallelism,
            long targetTimestamp,
            long runMs)
            throws Exception {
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
        if (restorePath != null) {
            conf.set(StateRecoveryOptions.SAVEPOINT_PATH, restorePath);
            conf.set(StateRecoveryOptions.RESTORE_MODE, RecoveryClaimMode.CLAIM);
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(parallelism, conf);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(300, CheckpointingMode.EXACTLY_ONCE);

        GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % KEYS);
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(keyFor, Long.MAX_VALUE, RateLimiterStrategy.perSecond(200), Types.STRING);

        env.fromSource(
                        source,
                        WatermarkStrategy.<String>forMonotonousTimestamps()
                                .withTimestampAssigner((element, recordTimestamp) -> System.currentTimeMillis()),
                        "keys",
                        Types.STRING)
                .keyBy(s -> s)
                .enableAsyncState()
                .process(new RegisterAndFireTimers(firedDir.getAbsolutePath(), targetTimestamp), Types.STRING)
                .name("register-and-fire-timers")
                .uid("register-and-fire-timers")
                .sinkTo(new DiscardingSink<>());

        JobClient client = env.executeAsync(restorePath == null ? "slatedb-timer-leg1" : "slatedb-timer-leg2");
        JobID jobId = client.getJobID();

        if (restorePath == null) {
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            File checkpoint = null;
            while (checkpoint == null && System.nanoTime() < deadline) {
                Thread.sleep(200);
                checkpoint = findLatestCheckpoint(checkpointDir, jobId);
            }
            if (checkpoint == null) {
                throw new IllegalStateException("leg 1 never produced a checkpoint");
            }
        }
        Thread.sleep(runMs);
        client.cancel().get();
        return jobId;
    }

    /**
     * Registers both timer kinds against a shared, fixed target, but only on this key's first
     * record ever (tracked in keyed state, so it survives the restore and is not repeated). Calling
     * registerXxxTimer again with the same, by-then-past timestamp after the timer has already
     * fired creates a brand new entry that is immediately eligible to fire - Flink's timer set only
     * de-duplicates a still-pending registration, it does not remember a timestamp it already fired.
     * Without this guard the first record after firing re-registers and re-fires, forever, for as
     * long as the key keeps receiving records (confirmed empirically: hundreds of firings per key
     * in an early run of this exact test, one for nearly every record after the target passed).
     */
    private static final class RegisterAndFireTimers extends KeyedProcessFunction<String, String, String> {
        private final String outputDir;
        private final long targetTimestamp;
        private transient int subtask;
        private transient ValueState<Boolean> registered;

        RegisterAndFireTimers(String outputDir, long targetTimestamp) {
            this.outputDir = outputDir;
            this.targetTimestamp = targetTimestamp;
        }

        @Override
        public void open(OpenContext ctx) {
            subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
            registered =
                    getRuntimeContext()
                            .getState(new ValueStateDescriptor<>("registered", Types.BOOLEAN));
        }

        @Override
        public void processElement(String value, Context ctx, Collector<String> out) {
            Boolean already = registered.value();
            if (already == null || !already) {
                ctx.timerService().registerEventTimeTimer(targetTimestamp);
                ctx.timerService().registerProcessingTimeTimer(targetTimestamp);
                registered.update(true);
            }
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) {
            String domain = ctx.timeDomain() == TimeDomain.EVENT_TIME ? "event" : "processing";
            append(outputDir, ctx.getCurrentKey(), domain, timestamp, subtask);
        }
    }

    private static void append(String dir, String key, String domain, long timestamp, int subtask) {
        try {
            Files.writeString(
                    firedFile(new File(dir), key, domain).toPath(),
                    "ts=" + timestamp + " subtask=" + subtask + "\n",
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static File firedFile(File dir, String key, String domain) {
        return new File(dir, key + "-" + domain + ".txt");
    }

    private static long countLines(File file) throws Exception {
        if (!file.isFile()) {
            return 0;
        }
        return Files.readAllLines(file.toPath()).stream().filter(line -> !line.trim().isEmpty()).count();
    }

    private static long countFiredLines(File dir) throws Exception {
        long total = 0;
        for (int k = 0; k < KEYS; k++) {
            for (String domain : new String[] {"event", "processing"}) {
                total += countLines(firedFile(dir, "key-" + k, domain));
            }
        }
        return total;
    }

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

    private static void deleteRecursively(File dir) {
        try (Stream<java.nio.file.Path> walk = Files.walk(dir.toPath())) {
            walk.sorted(Comparator.reverseOrder()).map(java.nio.file.Path::toFile).forEach(File::delete);
        } catch (Exception ignore) {
            // Temp cleanup is not one of the things being checked.
        }
    }
}
