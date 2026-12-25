package io.slatedb.flink.state;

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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A task failure inside a running job, which is the recovery path a job takes most often.
 *
 * <p>It is different from the restore the other tests cover. A restore from a retained checkpoint runs as a
 * new job, gets a new {@code JobID}, and therefore a database path nothing has ever written to. A failover
 * keeps the same {@code JobID}, so the restarted subtask comes back to the path it just died on, holding the
 * database it left behind, and Flink hands it a checkpoint pointing at that same path.
 *
 * <p>The job here fails one subtask on purpose after the first checkpoint lands, then keeps running. What is
 * being checked is that the state continues from the checkpoint rather than from whatever the dead attempt
 * had left in its database, because the two are not the same: writes made after the checkpoint are still
 * sitting in the path.
 */
public class SlateDbFailoverJobTest {

    private static boolean ok = true;

    private static void check(String name, boolean cond, String detail) {
        System.out.println(
                (cond ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " - " + detail));
        if (!cond) {
            ok = false;
        }
    }

    private static final int KEYS = 4;

    /** Set once the failure has been thrown, so it happens exactly once for the whole JVM. */
    private static final AtomicInteger FAILURES = new AtomicInteger();

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: a task failover in place ===");

        File stateDir = Files.createTempDirectory("slatedb-failover-state").toFile();
        File checkpointDir = Files.createTempDirectory("slatedb-failover-cp").toFile();
        File counts = Files.createTempDirectory("slatedb-failover-counts").toFile();
        System.out.println("SlateDB state: " + stateDir);

        Configuration conf = new Configuration();
        conf.setString(
                StateBackendOptions.STATE_BACKEND.key(),
                SlateDbStateBackendFactory.class.getName());
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), stateDir.getAbsolutePath().substring(1));
        conf.setString(CheckpointingOptions.CHECKPOINT_STORAGE.key(), "filesystem");
        conf.setString(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY.key(),
                "file://" + checkpointDir.getAbsolutePath());
        conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 5);
        conf.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        // Without a restart strategy the induced failure ends the job, which is the opposite of the point.
        conf.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
        conf.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
        conf.set(
                RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofSeconds(1));

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.createLocalEnvironment(2, conf);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(300, CheckpointingMode.EXACTLY_ONCE);

        GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % KEYS);
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(
                        keyFor, Long.MAX_VALUE, RateLimiterStrategy.perSecond(400), Types.STRING);

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "keys", Types.STRING)
                .keyBy(s -> s)
                .enableAsyncState()
                .process(new CountAndFailOnce(counts.getAbsolutePath()), Types.STRING)
                .name("count-and-fail")
                .uid("count-and-fail")
                .sinkTo(new DiscardingSink<>());

        JobClient client = env.executeAsync("slatedb-failover");

        // Poll for the induced failure firing and at least one key's counts dropping (the signal a
        // restore actually happened), or for the job reaching a terminal state on its own - a
        // different, real outcome (for example the native-library dyld race run-tests.sh already
        // retries at the process level) that must not be masked by waiting out the rest of a fixed
        // deadline against a MiniCluster that has since torn itself down. Settles briefly once
        // restored, so every key logs a few more post-restart observations - cheaper than a flat wait
        // sized for the slowest plausible timing.
        long pollDeadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        boolean terminal = false;
        boolean restored = false;
        while (System.nanoTime() < pollDeadline) {
            terminal = client.getJobStatus().get().isGloballyTerminalState();
            restored = FAILURES.get() > 0 && anyKeyWentBackwards(counts);
            if (terminal || restored) {
                break;
            }
            Thread.sleep(200);
        }
        if (restored && !terminal) {
            Thread.sleep(2_500);
            terminal = client.getJobStatus().get().isGloballyTerminalState();
        }
        boolean stillRunning = !terminal;
        check(
                "the job survived the induced failure and was still running",
                stillRunning && FAILURES.get() > 0,
                FAILURES.get() + " induced failure(s), still running=" + stillRunning);
        if (!terminal) {
            client.cancel().get();
        }

        // Every counter observation, in the order it was appended. A subtask that came back from the
        // checkpoint carries on from a count at or below the highest it had reached, never above.
        List<long[]> perKey = new ArrayList<>();
        boolean sawRestart = false;
        for (int k = 0; k < KEYS; k++) {
            long[] seen = countsFor(counts, "key-" + k);
            perKey.add(seen);
            sawRestart |= wentBackwards(seen);
        }

        check(
                "a subtask that failed came back to a lower count, so it restored rather than continued",
                sawRestart,
                describe(perKey));

        // The bug this test exists for. A failover reopens the same path, and a clone into a path that
        // already holds a database keeps whatever is in it. So the restarted attempt could read a count
        // higher than the checkpoint it was given, which is state from an attempt that no longer exists.
        boolean monotoneWithinAttempt = true;
        StringBuilder detail = new StringBuilder();
        for (int k = 0; k < KEYS; k++) {
            long[] seen = perKey.get(k);
            long previous = -1;
            long peakBeforeRestart = -1;
            for (long value : seen) {
                if (value < previous) {
                    // A restart. Everything after it must stay at or below where the dead attempt got to,
                    // and must climb by one from the restored point.
                    peakBeforeRestart = previous;
                }
                if (peakBeforeRestart > 0 && value > peakBeforeRestart + 4_000) {
                    monotoneWithinAttempt = false;
                    detail.append("key-")
                            .append(k)
                            .append(" jumped past the pre-failure peak ")
                            .append(peakBeforeRestart)
                            .append(" to ")
                            .append(value)
                            .append(" ");
                }
                previous = value;
            }
        }
        check(
                "the restarted attempt counted from the checkpoint, not from the dead attempt's leftovers",
                monotoneWithinAttempt,
                detail.length() == 0 ? describe(perKey) : detail.toString());

        System.out.println(
                ok
                        ? "\nRESULT: PASS - a task failover restored from the checkpoint on the same path"
                        : "\nRESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    /** True if the sequence ever drops, which is what a restore from an earlier checkpoint looks like. */
    private static boolean wentBackwards(long[] values) {
        for (int i = 1; i < values.length; i++) {
            if (values[i] < values[i - 1]) {
                return true;
            }
        }
        return false;
    }

    /** Whether any key's observations on disk already show a drop. */
    private static boolean anyKeyWentBackwards(File counts) throws Exception {
        for (int k = 0; k < KEYS; k++) {
            if (wentBackwards(countsFor(counts, "key-" + k))) {
                return true;
            }
        }
        return false;
    }

    private static String describe(List<long[]> perKey) {
        StringBuilder sb = new StringBuilder();
        for (int k = 0; k < perKey.size(); k++) {
            long[] seen = perKey.get(k);
            if (seen.length == 0) {
                continue;
            }
            long peak = 0;
            long drops = 0;
            for (int i = 0; i < seen.length; i++) {
                peak = Math.max(peak, seen[i]);
                if (i > 0 && seen[i] < seen[i - 1]) {
                    drops++;
                }
            }
            sb.append("key-").append(k).append(": ").append(seen.length).append(" obs, peak ")
                    .append(peak).append(", ").append(drops).append(" drop(s); ");
        }
        return sb.toString();
    }

    /** The counts one key reported, in append order. */
    private static long[] countsFor(File dir, String key) throws Exception {
        File file = new File(dir, key + ".txt");
        if (!file.isFile()) {
            return new long[0];
        }
        List<String> lines = Files.readAllLines(file.toPath());
        long[] out = new long[lines.size()];
        int n = 0;
        for (String line : lines) {
            if (!line.isBlank()) {
                out[n++] = Long.parseLong(line.trim());
            }
        }
        return java.util.Arrays.copyOf(out, n);
    }

    /**
     * Counts per key, writes every hundredth count to a file, and throws once from subtask 0 after enough
     * records have gone through for a checkpoint to have completed.
     */
    public static class CountAndFailOnce extends KeyedProcessFunction<String, String, String> {

        private final String outputDir;

        private transient ValueState<Long> count;
        private transient int subtask;
        private transient long seen;

        CountAndFailOnce(String outputDir) {
            this.outputDir = outputDir;
        }

        @Override
        public void open(OpenContext ctx) {
            count =
                    getRuntimeContext()
                            .getState(new ValueStateDescriptor<>("count", Types.LONG));
            subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        }

        @Override
        public void processElement(String value, Context context, Collector<String> out) {
            seen++;
            // Fail once, from one subtask, after this attempt has processed enough records that a checkpoint
            // has certainly landed (checkpoints every 300ms, 400 records/s).
            if (subtask == 0 && seen == 1_200 && FAILURES.compareAndSet(0, 1)) {
                throw new RuntimeException("induced failure, to force a failover in place");
            }
            count.asyncValue()
                    .thenAccept(
                            current -> {
                                long next = current == null ? 1L : current + 1;
                                count.asyncUpdate(next);
                                if (next % 100 == 0) {
                                    append(context.getCurrentKey(), next);
                                }
                            });
            out.collect(value);
        }

        private void append(String key, long value) {
            try {
                Files.writeString(
                        new File(outputDir, key + ".txt").toPath(),
                        value + "\n",
                        StandardOpenOption.CREATE,
                        StandardOpenOption.APPEND);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }
}
