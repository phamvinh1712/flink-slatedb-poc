package io.slatedb.flink.state;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.v2.AggregatingState;
import org.apache.flink.api.common.state.v2.AggregatingStateDescriptor;
import org.apache.flink.api.common.state.v2.ListState;
import org.apache.flink.api.common.state.v2.ListStateDescriptor;
import org.apache.flink.api.common.state.v2.MapState;
import org.apache.flink.api.common.state.v2.MapStateDescriptor;
import org.apache.flink.api.common.state.v2.ReducingState;
import org.apache.flink.api.common.state.v2.ReducingStateDescriptor;
import org.apache.flink.api.common.state.v2.StateFuture;
import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.state.v2.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.tuple.Tuple2;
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
import org.apache.flink.core.state.StateFutureUtils;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend;
import org.apache.flink.state.rocksdb.RocksDBOptions;
import org.apache.flink.streaming.api.TimeDomain;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.Collector;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static io.slatedb.flink.state.SlateDbBackendJobTest.check;
import static io.slatedb.flink.state.SlateDbBackendJobTest.deleteRecursively;
import static io.slatedb.flink.state.SlateDbBackendJobTest.findLatestCheckpoint;
import static io.slatedb.flink.state.SlateDbBackendJobTest.lng;
import static io.slatedb.flink.state.SlateDbBackendJobTest.observations;
import static io.slatedb.flink.state.SlateDbBackendJobTest.ok;

/**
 * MIGRATION-PLAN.md Phase 4 step 3: a real job, checkpointed under RocksDB, stopped with a canonical
 * savepoint, and picked back up by this backend under async state - the cross-backend test proves the
 * importer handles every state shape and parallelism combination; this proves a whole job keeps running
 * correctly once it does.
 *
 * <p>Leg 1 runs synchronous v1 state on {@code EmbeddedRocksDBStateBackend}, since a running SlateDB job
 * cannot itself produce a canonical savepoint (see {@link SlateDbPinnedLimitsTest#canonicalSavepointFails}) -
 * the only way to get one is to have RocksDB write it. Leg 1 stops with {@code
 * SavepointFormatType.CANONICAL}. Leg 2 restores the same job graph under async v2 state on SlateDB, at
 * the same parallelism; leg 2b restores the same savepoint copy again at double the parallelism, a rescale
 * through the same import path. Leg 2c reruns legs 1 and 2 with the HEAP timer factory instead of ROCKSDB,
 * since {@code state.backend.rocksdb.timer-service.factory} changes how RocksDB itself stores a pending
 * timer, and both have to import correctly. Leg 2d takes a NATIVE savepoint instead of a canonical one and
 * checks that restoring it fails with the same clear message a SlateDB checkpoint handle mismatch already
 * produces, rather than some new, more confusing failure out of the canonical-import path.
 *
 * <p>Every state kind is tied to one per-key counter, exactly as in {@link SlateDbBackendJobTest}: a map
 * whose values always sum to the count, a reducing total and an aggregating mean that both equal it (or a
 * simple function of it), and a list that only ever grows. One TTL value state is written once, holding
 * the wall clock at that moment, so its age at any later read proves the write crossed the restore. Both
 * an event-time and a processing-time timer are registered once per key, against a target computed before
 * leg 1 starts and comfortably in the future of leg 1's own short run - restoring into leg 2 lets the
 * source's continuing wall-clock-timestamped records push the watermark past it and the processing clock
 * past it too, so each fires exactly once. Registration is guarded by a dedicated boolean state, not by
 * whether the counter is still null: re-registering an already-fired timer's now-past timestamp creates a
 * new entry that fires immediately, and does so again on the next record, forever (see {@link
 * SlateDbTimerRescaleJobTest}, which hit exactly this before adding the guard).
 *
 * <p>CLAIM mode may delete a restored savepoint once it is subsumed, so legs 2 and 2b each restore from
 * their own copy of the one savepoint leg 1 produced.
 *
 * <pre>
 * mvn -q test-compile
 * java --enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native \
 *      -cp "target/classes:target/test-classes:$(cat cp.txt)" \
 *      io.slatedb.flink.state.SlateDbRocksToSlateMigrationTest
 * </pre>
 */
public class SlateDbRocksToSlateMigrationTest {

    private static final int KEYS = 6;
    private static final int BUCKETS = 150;
    private static final int OBSERVE_EVERY = 25;
    private static final int MAX_PARALLELISM = 128;
    private static final int PARALLELISM_1 = 2;
    private static final int PARALLELISM_2B = 4;
    private static final int RATE = 200;
    private static final long CHECKPOINT_INTERVAL_MS = 300;

    /**
     * How far past leg 1's start both timer targets sit. Leg 1's own run - checkpoint wait, a short extra
     * run, a savepoint trigger and cancel - has to stay comfortably under this.
     */
    private static final long TIMER_OFFSET_MS = 15_000;

    /** Leg 1: just long enough to checkpoint and register every key's timers. */
    private static final long LEG1_EXTRA_RUN_MS = 2_000;

    private static final Duration CHECKPOINT_WAIT_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration MIGRATION_POLL_TIMEOUT = Duration.ofSeconds(60);

    public static void main(String[] args) throws Exception {
        System.out.println("=== RocksDB -> SlateDB canonical savepoint migration ===");

        runMigrationScenario(
                "ROCKSDB timer factory", EmbeddedRocksDBStateBackend.PriorityQueueStateType.ROCKSDB, true);
        runMigrationScenario(
                "HEAP timer factory", EmbeddedRocksDBStateBackend.PriorityQueueStateType.HEAP, false);
        runNativeSavepointRejected();

        System.out.println();
        System.out.println(ok ? "RESULT: PASS" : "RESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    /**
     * Legs 1, 2 and (if {@code alsoRescale}) 2b: a RocksDB source job, a canonical savepoint, and one or
     * two SlateDB restores of it.
     */
    private static void runMigrationScenario(
            String label,
            EmbeddedRocksDBStateBackend.PriorityQueueStateType timerFactory,
            boolean alsoRescale)
            throws Exception {
        System.out.println("--- " + label);
        File rocksCheckpointDir = tempDir("migration-rocks-cp");
        File savepointDir = tempDir("migration-savepoint");
        File countsDir = tempDir("migration-counts");
        File slateStateDir2 = tempDir("migration-slate-state-2");
        File slateCheckpointDir2 = tempDir("migration-slate-cp-2");
        File savepointCopy2 = tempDir("migration-savepoint-copy-2");
        File countsDir2b = tempDir("migration-counts-2b");
        File slateStateDir2b = tempDir("migration-slate-state-2b");
        File slateCheckpointDir2b = tempDir("migration-slate-cp-2b");
        File savepointCopy2b = tempDir("migration-savepoint-copy-2b");
        try {
            long targetTimestamp = System.currentTimeMillis() + TIMER_OFFSET_MS;

            Configuration rocksConf = withCheckpointing(rocksDbConf(timerFactory), rocksCheckpointDir);
            JobClient rocksClient =
                    startRocksLeg(rocksConf, PARALLELISM_1, countsDir.getAbsolutePath(), targetTimestamp);
            File checkpoint =
                    waitForCheckpoint(rocksCheckpointDir, rocksClient.getJobID(), CHECKPOINT_WAIT_TIMEOUT);
            check(label + ": leg 1 (RocksDB) is up and checkpointing", checkpoint != null, "");
            Thread.sleep(LEG1_EXTRA_RUN_MS);

            long[] leg1Max = maxCounts(countsDir);
            long leg1Fires = 0;
            for (int k = 0; k < KEYS; k++) {
                String key = "key-" + k;
                leg1Fires += timerFireCount(countsDir, key, "event") + timerFireCount(countsDir, key, "processing");
            }
            check(
                    label + ": no timer fired during leg 1 (target still in the future)",
                    leg1Fires == 0,
                    leg1Fires + " firing(s) already recorded");

            String savepointPath =
                    triggerSavepointAndCancel(rocksClient, savepointDir, SavepointFormatType.CANONICAL);
            check(label + ": leg 1 produced a canonical savepoint", savepointPath != null, "");
            if (savepointPath == null) {
                return;
            }

            System.out.println("--- " + label + ": leg 2 (SlateDB restore, same parallelism)");
            copyDirectory(asLocalFile(savepointPath), savepointCopy2);
            Configuration slateConf2 = withCheckpointing(slatedbConf(slateStateDir2), slateCheckpointDir2);
            slateConf2.set(StateRecoveryOptions.SAVEPOINT_PATH, savepointCopy2.getAbsolutePath());
            slateConf2.set(StateRecoveryOptions.RESTORE_MODE, RecoveryClaimMode.CLAIM);
            JobClient slateClient2 =
                    startSlateLeg(slateConf2, PARALLELISM_1, countsDir.getAbsolutePath(), targetTimestamp);
            waitForMigrationProgress(countsDir, leg1Max, MIGRATION_POLL_TIMEOUT);
            slateClient2.cancel().get(30, TimeUnit.SECONDS);
            checkMigratedLeg(label + ": leg 2", countsDir, leg1Max);

            if (alsoRescale) {
                System.out.println("--- " + label + ": leg 2b (SlateDB restore, doubled parallelism)");
                copyDirectory(asLocalFile(savepointPath), savepointCopy2b);
                Configuration slateConf2b =
                        withCheckpointing(slatedbConf(slateStateDir2b), slateCheckpointDir2b);
                slateConf2b.set(StateRecoveryOptions.SAVEPOINT_PATH, savepointCopy2b.getAbsolutePath());
                slateConf2b.set(StateRecoveryOptions.RESTORE_MODE, RecoveryClaimMode.CLAIM);
                JobClient slateClient2b =
                        startSlateLeg(
                                slateConf2b, PARALLELISM_2B, countsDir2b.getAbsolutePath(), targetTimestamp);
                waitForMigrationProgress(countsDir2b, leg1Max, MIGRATION_POLL_TIMEOUT);
                slateClient2b.cancel().get(30, TimeUnit.SECONDS);
                checkMigratedLeg(label + ": leg 2b (doubled parallelism)", countsDir2b, leg1Max);
            }
        } finally {
            deleteRecursively(rocksCheckpointDir);
            deleteRecursively(savepointDir);
            deleteRecursively(countsDir);
            deleteRecursively(slateStateDir2);
            deleteRecursively(slateCheckpointDir2);
            deleteRecursively(savepointCopy2);
            deleteRecursively(countsDir2b);
            deleteRecursively(slateStateDir2b);
            deleteRecursively(slateCheckpointDir2b);
            deleteRecursively(savepointCopy2b);
        }
    }

    /** Leg 2d: a NATIVE savepoint is a different, RocksDB-specific handle shape - not canonical, and not
     * a SlateDB checkpoint either, so it has to fail the same way any other foreign handle would. */
    private static void runNativeSavepointRejected() throws Exception {
        System.out.println("--- leg 2d: a NATIVE-format savepoint is refused cleanly, not garbled");
        File rocksCheckpointDir = tempDir("migration-native-cp");
        File savepointDir = tempDir("migration-native-sp");
        File countsDir = tempDir("migration-native-counts");
        File slateStateDir = tempDir("migration-native-slate-state");
        try {
            long targetTimestamp = System.currentTimeMillis() + TIMER_OFFSET_MS;
            Configuration rocksConf =
                    withCheckpointing(
                            rocksDbConf(EmbeddedRocksDBStateBackend.PriorityQueueStateType.ROCKSDB),
                            rocksCheckpointDir);
            JobClient rocksClient =
                    startRocksLeg(rocksConf, PARALLELISM_1, countsDir.getAbsolutePath(), targetTimestamp);
            File checkpoint =
                    waitForCheckpoint(rocksCheckpointDir, rocksClient.getJobID(), CHECKPOINT_WAIT_TIMEOUT);
            check("leg 2d: RocksDB source job is up and checkpointing", checkpoint != null, "");
            Thread.sleep(LEG1_EXTRA_RUN_MS);

            String savepointPath = triggerSavepointAndCancel(rocksClient, savepointDir, SavepointFormatType.NATIVE);
            check("leg 2d: RocksDB job produced a NATIVE savepoint", savepointPath != null, "");
            if (savepointPath == null) {
                return;
            }

            Configuration slateConf = slatedbConf(slateStateDir);
            slateConf.set(StateRecoveryOptions.SAVEPOINT_PATH, savepointPath);
            slateConf.set(StateRecoveryOptions.RESTORE_MODE, RecoveryClaimMode.CLAIM);
            StreamExecutionEnvironment restoreEnv =
                    StreamExecutionEnvironment.createLocalEnvironment(PARALLELISM_1, slateConf);
            restoreEnv.setRuntimeMode(RuntimeExecutionMode.STREAMING);
            restoreEnv.setMaxParallelism(MAX_PARALLELISM);
            restoreEnv.enableCheckpointing(CHECKPOINT_INTERVAL_MS, CheckpointingMode.EXACTLY_ONCE);

            GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % KEYS);
            DataGeneratorSource<String> source =
                    new DataGeneratorSource<>(
                            keyFor, Long.MAX_VALUE, RateLimiterStrategy.perSecond(RATE), Types.STRING);
            restoreEnv
                    .fromSource(source, eventTimeStrategy(), "keys", Types.STRING)
                    .keyBy(s -> s)
                    .enableAsyncState()
                    .process(new AsyncTrackPerKey(countsDir.getAbsolutePath(), targetTimestamp), Types.STRING)
                    .name("track-per-key")
                    .uid("track-per-key")
                    .sinkTo(new DiscardingSink<>());

            Throwable failure = runToFailure(restoreEnv, "native-savepoint-restore", Duration.ofSeconds(30));
            check(
                    "leg 2d: restoring a NATIVE savepoint fails",
                    failure != null,
                    failure == null ? "job ran to completion" : "");
            check(
                    "leg 2d: the refusal is the existing clear message, not a garbled parse",
                    failure != null
                            && chainContains(failure, "A SlateDB job can only restore from a SlateDB checkpoint"),
                    failure == null ? "" : describeFailure(failure));
        } finally {
            deleteRecursively(rocksCheckpointDir);
            deleteRecursively(savepointDir);
            deleteRecursively(countsDir);
            deleteRecursively(slateStateDir);
        }
    }

    // ------------------------------------------------------------------------------------------
    // Configuration
    // ------------------------------------------------------------------------------------------

    private static Configuration rocksDbConf(EmbeddedRocksDBStateBackend.PriorityQueueStateType timerFactory) {
        Configuration conf = new Configuration();
        conf.setString(StateBackendOptions.STATE_BACKEND.key(), "rocksdb");
        conf.setString(RestartStrategyOptions.RESTART_STRATEGY.key(), "none");
        conf.set(RocksDBOptions.TIMER_SERVICE_FACTORY, timerFactory);
        return conf;
    }

    private static Configuration slatedbConf(File stateDir) {
        Configuration conf = new Configuration();
        conf.setString(StateBackendOptions.STATE_BACKEND.key(), SlateDbStateBackendFactory.class.getName());
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), stateDir.getAbsolutePath().substring(1));
        conf.setString(RestartStrategyOptions.RESTART_STRATEGY.key(), "none");
        return conf;
    }

    private static Configuration withCheckpointing(Configuration conf, File checkpointDir) {
        conf.setString(CheckpointingOptions.CHECKPOINT_STORAGE.key(), "filesystem");
        conf.setString(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY.key(), "file://" + checkpointDir.getAbsolutePath());
        conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 5);
        conf.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        return conf;
    }

    // ------------------------------------------------------------------------------------------
    // Job graphs
    // ------------------------------------------------------------------------------------------

    private static JobClient startRocksLeg(
            Configuration conf, int parallelism, String countsDir, long targetTimestamp) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(parallelism, conf);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setMaxParallelism(MAX_PARALLELISM);
        env.enableCheckpointing(CHECKPOINT_INTERVAL_MS, CheckpointingMode.EXACTLY_ONCE);

        GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % KEYS);
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(
                        keyFor, Long.MAX_VALUE, RateLimiterStrategy.perSecond(RATE), Types.STRING);

        env.fromSource(source, eventTimeStrategy(), "keys", Types.STRING)
                .keyBy(s -> s)
                .process(new SyncTrackPerKey(countsDir, targetTimestamp), Types.STRING)
                .name("track-per-key")
                .uid("track-per-key")
                .sinkTo(new DiscardingSink<>());

        return env.executeAsync("rocks-leg");
    }

    private static JobClient startSlateLeg(
            Configuration conf, int parallelism, String countsDir, long targetTimestamp) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(parallelism, conf);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.setMaxParallelism(MAX_PARALLELISM);
        env.enableCheckpointing(CHECKPOINT_INTERVAL_MS, CheckpointingMode.EXACTLY_ONCE);

        GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % KEYS);
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(
                        keyFor, Long.MAX_VALUE, RateLimiterStrategy.perSecond(RATE), Types.STRING);

        env.fromSource(source, eventTimeStrategy(), "keys", Types.STRING)
                .keyBy(s -> s)
                .enableAsyncState()
                .process(new AsyncTrackPerKey(countsDir, targetTimestamp), Types.STRING)
                .name("track-per-key")
                .uid("track-per-key")
                .sinkTo(new DiscardingSink<>());

        return env.executeAsync("slate-leg");
    }

    private static WatermarkStrategy<String> eventTimeStrategy() {
        return WatermarkStrategy.<String>forMonotonousTimestamps()
                .withTimestampAssigner((element, recordTimestamp) -> System.currentTimeMillis());
    }

    private static String triggerSavepointAndCancel(JobClient client, File savepointDir, SavepointFormatType format)
            throws Exception {
        String path = client.triggerSavepoint(savepointDir.getAbsolutePath(), format).get(30, TimeUnit.SECONDS);
        client.cancel().get(30, TimeUnit.SECONDS);
        return path;
    }

    // ------------------------------------------------------------------------------------------
    // Waiting and checking
    // ------------------------------------------------------------------------------------------

    private static File waitForCheckpoint(File checkpointDir, JobID jobId, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        File checkpoint = null;
        while (checkpoint == null && System.nanoTime() < deadline) {
            Thread.sleep(200);
            checkpoint = findLatestCheckpoint(checkpointDir, jobId);
        }
        return checkpoint;
    }

    /**
     * Waits until every key has fired both timer kinds, counted past leg 1's own stop point, and recorded
     * an observation whose map has grown past the 128-entry page - checking the observation directly
     * rather than inferring it from the count. A restored timer target that is already overdue fires on
     * the very next tick, so the count alone can clear {@code MAX_PARALLELISM} while the last observation
     * on file still sits at an earlier {@code OBSERVE_EVERY} boundary below it; polling the observation
     * itself waits out that lag instead of racing it.
     */
    private static void waitForMigrationProgress(File countsDir, long[] leg1Max, Duration timeout)
            throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            boolean allReady = true;
            for (int k = 0; k < KEYS; k++) {
                String key = "key-" + k;
                long[] range = keyRange(countsDir, key);
                long et = timerFireCount(countsDir, key, "event");
                long pt = timerFireCount(countsDir, key, "processing");
                List<Map<String, String>> obs = observations(countsDir, key);
                boolean pastPage = !obs.isEmpty() && lng(obs.get(obs.size() - 1), "mapEntries") > MAX_PARALLELISM;
                if (range[1] <= leg1Max[k] || et < 1 || pt < 1 || !pastPage) {
                    allReady = false;
                    break;
                }
            }
            if (allReady) {
                return;
            }
            Thread.sleep(200);
        }
    }

    private static void checkMigratedLeg(String label, File countsDir, long[] leg1Max) throws Exception {
        long[] finalMax = maxCounts(countsDir);
        long now = System.currentTimeMillis();
        for (int k = 0; k < KEYS; k++) {
            String key = "key-" + k;
            check(
                    label + ": " + key + " continues counting above leg 1's stop point",
                    finalMax[k] > leg1Max[k],
                    "leg1 max=" + leg1Max[k] + " final max=" + finalMax[k]);

            List<Map<String, String>> obs = observations(countsDir, key);
            if (obs.isEmpty()) {
                check(label + ": " + key + " has an observation after restore", false, "no observations recorded");
                continue;
            }
            Map<String, String> last = obs.get(obs.size() - 1);
            long n = lng(last, "n");
            check(
                    label + ": " + key + " last observation is past leg 1's stop point",
                    n > leg1Max[k],
                    "n=" + n + " leg1Max=" + leg1Max[k]);
            check(
                    label + ": " + key + " map sum equals n",
                    lng(last, "mapSum") == n,
                    "mapSum=" + last.get("mapSum") + " n=" + n);
            check(
                    label + ": " + key + " map iteration crosses the 128-entry page",
                    lng(last, "mapEntries") > 128,
                    "mapEntries=" + last.get("mapEntries"));
            check(
                    label + ": " + key + " reducing total equals n",
                    lng(last, "reducingTotal") == n,
                    "reducingTotal=" + last.get("reducingTotal"));
            double mean = Double.parseDouble(last.get("aggMean"));
            double expectedMean = (n + 1) / 2.0;
            check(
                    label + ": " + key + " aggregating mean is (n+1)/2",
                    Math.abs(mean - expectedMean) < 1e-6,
                    "mean=" + mean + " expected=" + expectedMean);
            check(
                    label + ": " + key + " list size equals n",
                    lng(last, "listSize") == n,
                    "listSize=" + last.get("listSize"));
            check(
                    label + ": " + key + " list's last element equals n",
                    lng(last, "listLast") == n,
                    "listLast=" + last.get("listLast"));
            long ttlWritten = lng(last, "ttlWritten");
            check(
                    label + ": " + key + " TTL value carried its write timestamp across the restore",
                    ttlWritten > 0 && (now - ttlWritten) > 500,
                    "ttlWritten=" + ttlWritten + " age=" + (now - ttlWritten) + "ms");

            long et = timerFireCount(countsDir, key, "event");
            long pt = timerFireCount(countsDir, key, "processing");
            check(label + ": " + key + " event-time timer fired exactly once", et == 1, "fired " + et + " times");
            check(
                    label + ": " + key + " processing-time timer fired exactly once",
                    pt == 1,
                    "fired " + pt + " times");
        }
    }

    // ------------------------------------------------------------------------------------------
    // Failure inspection (leg 2d)
    // ------------------------------------------------------------------------------------------

    private static Throwable runToFailure(StreamExecutionEnvironment env, String jobName, Duration timeout) {
        try {
            JobClient client = env.executeAsync(jobName);
            client.getJobExecutionResult().get(timeout.toSeconds(), TimeUnit.SECONDS);
            return null;
        } catch (Throwable t) {
            return t;
        }
    }

    private static Throwable rootCause(Throwable t) {
        Throwable r = t;
        while (r.getCause() != null && r.getCause() != r) {
            r = r.getCause();
        }
        return r;
    }

    private static String describeFailure(Throwable t) {
        Throwable r = rootCause(t);
        return r.getClass().getSimpleName() + ": " + (r.getMessage() == null ? "" : r.getMessage());
    }

    private static boolean chainContains(Throwable t, String needle) {
        Throwable cur = t;
        while (cur != null) {
            if (cur.getMessage() != null && cur.getMessage().contains(needle)) {
                return true;
            }
            Throwable next = cur.getCause();
            cur = next == cur ? null : next;
        }
        return false;
    }

    // ------------------------------------------------------------------------------------------
    // Disk bookkeeping - min/max counts, observations, timer firings
    // ------------------------------------------------------------------------------------------

    private static File tempDir(String prefix) throws Exception {
        return Files.createTempDirectory(prefix).toFile();
    }

    /** {@code triggerSavepoint} returns a {@code file:}-qualified path, not a raw filesystem one; a restore
     * can take that string as-is, but {@code new File(...)} on it looks for a literal directory named
     * {@code file:}. Strips the scheme so the path can be copied on disk. */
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

    private static synchronized void record(String dir, String key, long count) {
        try {
            File file = new File(dir, key);
            long min = count;
            long max = count;
            if (file.exists()) {
                String[] parts = Files.readString(file.toPath()).trim().split(" ");
                min = Math.min(min, Long.parseLong(parts[0]));
                max = Math.max(max, Long.parseLong(parts[1]));
            }
            Files.writeString(file.toPath(), min + " " + max);
        } catch (Exception e) {
            throw new RuntimeException("Could not record count for " + key, e);
        }
    }

    private static synchronized void appendObservation(String dir, String key, String line) {
        try {
            Files.writeString(
                    new File(dir, key + ".obs").toPath(),
                    line + "\n",
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (Exception e) {
            throw new RuntimeException("Could not record observation for " + key, e);
        }
    }

    private static synchronized void recordTimerFire(String dir, String key, String domain) {
        try {
            Files.writeString(
                    new File(dir, key + "-" + domain + ".fired").toPath(),
                    "x\n",
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (Exception e) {
            throw new RuntimeException("Could not record timer fire for " + key, e);
        }
    }

    private static long timerFireCount(File dir, String key, String domain) throws Exception {
        File file = new File(dir, key + "-" + domain + ".fired");
        if (!file.exists()) {
            return 0;
        }
        return Files.readAllLines(file.toPath()).stream().filter(l -> !l.isBlank()).count();
    }

    private static synchronized long[] keyRange(File dir, String key) throws Exception {
        File file = new File(dir, key);
        if (!file.exists()) {
            return new long[] {0L, 0L};
        }
        String[] parts = Files.readString(file.toPath()).trim().split(" ");
        return new long[] {Long.parseLong(parts[0]), Long.parseLong(parts[1])};
    }

    private static long[] maxCounts(File dir) throws Exception {
        long[] max = new long[KEYS];
        for (int k = 0; k < KEYS; k++) {
            max[k] = keyRange(dir, "key-" + k)[1];
        }
        return max;
    }

    // ------------------------------------------------------------------------------------------
    // Shared state helpers
    // ------------------------------------------------------------------------------------------

    /** TTL config the v2 state path accepts - the compaction-filter cleanup strategy is the only one
     * {@code TtlStateFactory} allows there, and it works just as well for v1. */
    private static StateTtlConfig ttlConfig() {
        return StateTtlConfig.newBuilder(Duration.ofHours(1))
                .updateTtlOnCreateAndWrite()
                .neverReturnExpired()
                .cleanupInRocksdbCompactFilter(1000)
                .build();
    }

    /** Bucket for the n-th record. BUCKETS stays under {@code MAX_PARALLELISM} so a key that has run
     * long enough to fill every bucket has also crossed the 128-entry page the plan calls for. */
    private static String bucketFor(long n) {
        return String.format("b%04d", n % BUCKETS);
    }

    // ------------------------------------------------------------------------------------------
    // Leg 1: RocksDB, synchronous v1 state
    // ------------------------------------------------------------------------------------------

    private static final class SyncTrackPerKey extends KeyedProcessFunction<String, String, String> {
        private final String outputDir;
        private final long targetTimestamp;

        private transient org.apache.flink.api.common.state.ValueState<Long> count;
        private transient org.apache.flink.api.common.state.MapState<String, Long> buckets;
        private transient org.apache.flink.api.common.state.ReducingState<Long> total;
        private transient org.apache.flink.api.common.state.AggregatingState<Long, Double> mean;
        private transient org.apache.flink.api.common.state.ListState<Long> history;
        private transient org.apache.flink.api.common.state.ValueState<Long> ttlWritten;
        private transient org.apache.flink.api.common.state.ValueState<Boolean> registered;

        SyncTrackPerKey(String outputDir, long targetTimestamp) {
            this.outputDir = outputDir;
            this.targetTimestamp = targetTimestamp;
        }

        @Override
        public void open(OpenContext ctx) {
            count = getRuntimeContext()
                    .getState(new org.apache.flink.api.common.state.ValueStateDescriptor<>("count", Types.LONG));
            buckets = getRuntimeContext()
                    .getMapState(
                            new org.apache.flink.api.common.state.MapStateDescriptor<>(
                                    "buckets", Types.STRING, Types.LONG));
            total = getRuntimeContext()
                    .getReducingState(
                            new org.apache.flink.api.common.state.ReducingStateDescriptor<>(
                                    "total", Long::sum, Types.LONG));
            mean = getRuntimeContext()
                    .getAggregatingState(
                            new org.apache.flink.api.common.state.AggregatingStateDescriptor<
                                    Long, Tuple2<Long, Long>, Double>(
                                    "mean",
                                    new SlateDbBackendJobTest.RunningMean(),
                                    Types.TUPLE(Types.LONG, Types.LONG)));
            history = getRuntimeContext()
                    .getListState(
                            new org.apache.flink.api.common.state.ListStateDescriptor<>("history", Types.LONG));
            org.apache.flink.api.common.state.ValueStateDescriptor<Long> ttlDesc =
                    new org.apache.flink.api.common.state.ValueStateDescriptor<>("ttl-written", Types.LONG);
            ttlDesc.enableTimeToLive(ttlConfig());
            ttlWritten = getRuntimeContext().getState(ttlDesc);
            registered = getRuntimeContext()
                    .getState(
                            new org.apache.flink.api.common.state.ValueStateDescriptor<>(
                                    "registered", Types.BOOLEAN));
        }

        @Override
        public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
            Boolean already = registered.value();
            if (already == null || !already) {
                ctx.timerService().registerEventTimeTimer(targetTimestamp);
                ctx.timerService().registerProcessingTimeTimer(targetTimestamp);
                registered.update(true);
            }

            Long current = count.value();
            long n = (current == null ? 0L : current) + 1L;
            record(outputDir, value, n);
            count.update(n);
            total.add(1L);
            mean.add(n);
            String bucket = bucketFor(n);
            Long old = buckets.get(bucket);
            buckets.put(bucket, old == null ? 1L : old + 1L);
            history.add(n);
            if (ttlWritten.value() == null) {
                ttlWritten.update(System.currentTimeMillis());
            }
            if (n % OBSERVE_EVERY == 0) {
                observe(value, n);
            }
        }

        private void observe(String key, long n) throws Exception {
            Observation obs = new Observation(n);
            for (Map.Entry<String, Long> entry : buckets.entries()) {
                obs.mapSum += entry.getValue();
                obs.mapEntries++;
            }
            Long t = total.get();
            obs.reducingTotal = t == null ? -1L : t;
            Double m = mean.get();
            obs.aggMean = m == null ? -1.0 : m;
            Iterable<Long> all = history.get();
            if (all != null) {
                for (Long v : all) {
                    obs.listSize++;
                    obs.listLast = v;
                }
            }
            Long w = ttlWritten.value();
            obs.ttlWritten = w == null ? -1L : w;
            appendObservation(outputDir, key, obs.toLine());
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) {
            String domain = ctx.timeDomain() == TimeDomain.EVENT_TIME ? "event" : "processing";
            recordTimerFire(outputDir, ctx.getCurrentKey(), domain);
        }
    }

    // ------------------------------------------------------------------------------------------
    // Legs 2/2b/2c/2d: SlateDB, asynchronous v2 state
    // ------------------------------------------------------------------------------------------

    private static final class AsyncTrackPerKey extends KeyedProcessFunction<String, String, String> {
        private final String outputDir;
        private final long targetTimestamp;

        private transient ValueState<Long> count;
        private transient MapState<String, Long> buckets;
        private transient ReducingState<Long> total;
        private transient AggregatingState<Long, Double> mean;
        private transient ListState<Long> history;
        private transient ValueState<Long> ttlWritten;
        private transient ValueState<Boolean> registered;

        AsyncTrackPerKey(String outputDir, long targetTimestamp) {
            this.outputDir = outputDir;
            this.targetTimestamp = targetTimestamp;
        }

        @Override
        public void open(OpenContext ctx) {
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("count", Types.LONG));
            buckets = getRuntimeContext()
                    .getMapState(new MapStateDescriptor<>("buckets", Types.STRING, Types.LONG));
            total = getRuntimeContext()
                    .getReducingState(new ReducingStateDescriptor<>("total", Long::sum, Types.LONG));
            mean = getRuntimeContext()
                    .getAggregatingState(
                            new AggregatingStateDescriptor<Long, Tuple2<Long, Long>, Double>(
                                    "mean",
                                    new SlateDbBackendJobTest.RunningMean(),
                                    Types.TUPLE(Types.LONG, Types.LONG)));
            history = getRuntimeContext().getListState(new ListStateDescriptor<>("history", Types.LONG));
            ValueStateDescriptor<Long> ttlDesc = new ValueStateDescriptor<>("ttl-written", Types.LONG);
            ttlDesc.enableTimeToLive(ttlConfig());
            ttlWritten = getRuntimeContext().getState(ttlDesc);
            registered = getRuntimeContext().getState(new ValueStateDescriptor<>("registered", Types.BOOLEAN));
        }

        @Override
        public void processElement(String value, Context ctx, Collector<String> out) {
            Boolean already = registered.value();
            if (already == null || !already) {
                ctx.timerService().registerEventTimeTimer(targetTimestamp);
                ctx.timerService().registerProcessingTimeTimer(targetTimestamp);
                registered.update(true);
            }

            // Chained rather than fired off together: the executor runs all reads in a batch before all
            // writes in that batch, so an unchained get next to a put would see the value from before it.
            count.asyncValue()
                    .thenCompose(
                            current -> {
                                long n = (current == null ? 0L : current) + 1L;
                                record(outputDir, value, n);
                                return count.asyncUpdate(n).thenApply(ignored -> n);
                            })
                    .thenCompose(n -> total.asyncAdd(1L).thenApply(ignored -> n))
                    .thenCompose(n -> mean.asyncAdd(n).thenApply(ignored -> n))
                    .thenCompose(
                            n -> {
                                String bucket = bucketFor(n);
                                return buckets.asyncGet(bucket)
                                        .thenCompose(
                                                old -> buckets.asyncPut(bucket, old == null ? 1L : old + 1L))
                                        .thenApply(ignored -> n);
                            })
                    .thenCompose(n -> history.asyncAddAll(List.of(n)).thenApply(ignored -> n))
                    .thenCompose(
                            n ->
                                    ttlWritten
                                            .asyncValue()
                                            .thenCompose(
                                                    existing ->
                                                            existing == null
                                                                    ? ttlWritten.asyncUpdate(
                                                                            System.currentTimeMillis())
                                                                    : StateFutureUtils.<Void>completedVoidFuture())
                                            .thenApply(ignored -> n))
                    .thenCompose(
                            n -> {
                                if (n % OBSERVE_EVERY != 0) {
                                    return StateFutureUtils.<Void>completedVoidFuture();
                                }
                                return observe(value, n);
                            });
        }

        private StateFuture<Void> observe(String key, long n) {
            Observation obs = new Observation(n);
            long[] listSize = {0};
            long[] listLast = {-1L};
            return buckets.asyncEntries()
                    .thenCompose(
                            entries ->
                                    entries.onNext(
                                            entry -> {
                                                obs.mapSum += entry.getValue();
                                                obs.mapEntries++;
                                            }))
                    .thenCompose(ignored -> total.asyncGet())
                    .thenCompose(
                            t -> {
                                obs.reducingTotal = t == null ? -1L : t;
                                return mean.asyncGet();
                            })
                    .thenCompose(
                            m -> {
                                obs.aggMean = m == null ? -1.0 : m;
                                return history.asyncGet();
                            })
                    .thenCompose(
                            it ->
                                    it.onNext(
                                            v -> {
                                                listSize[0]++;
                                                listLast[0] = v;
                                            }))
                    .thenCompose(ignored -> ttlWritten.asyncValue())
                    .thenCompose(
                            w -> {
                                obs.ttlWritten = w == null ? -1L : w;
                                obs.listSize = listSize[0];
                                obs.listLast = listLast[0];
                                return StateFutureUtils.<Void>completedVoidFuture();
                            })
                    .thenAccept(ignored -> appendObservation(outputDir, key, obs.toLine()));
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) {
            String domain = ctx.timeDomain() == TimeDomain.EVENT_TIME ? "event" : "processing";
            recordTimerFire(outputDir, ctx.getCurrentKey(), domain);
        }
    }

    /** One round of reads, as written to disk. */
    private static final class Observation {
        final long n;
        long mapSum;
        long mapEntries;
        long reducingTotal;
        double aggMean;
        long listSize;
        long listLast;
        long ttlWritten;

        Observation(long n) {
            this.n = n;
        }

        String toLine() {
            return "n="
                    + n
                    + " mapSum="
                    + mapSum
                    + " mapEntries="
                    + mapEntries
                    + " reducingTotal="
                    + reducingTotal
                    + " aggMean="
                    + aggMean
                    + " listSize="
                    + listSize
                    + " listLast="
                    + listLast
                    + " ttlWritten="
                    + ttlWritten;
        }
    }
}
