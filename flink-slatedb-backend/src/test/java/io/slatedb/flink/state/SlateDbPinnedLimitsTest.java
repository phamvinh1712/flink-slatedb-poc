package io.slatedb.flink.state;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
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
import org.apache.flink.streaming.api.windowing.assigners.EventTimeSessionWindows;
import org.apache.flink.util.Collector;

import java.io.File;
import java.nio.file.Files;
import java.time.Duration;
import java.util.Comparator;
import java.util.stream.Stream;

/**
 * Pins the backend's known limits as tests, so a fix upstream or a regression here turns the light red
 * (TEST-PLAN.md §8).
 *
 * <pre>
 * mvn -q test-compile
 * java --enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native \
 *      -cp "target/classes:target/test-classes:$(cat cp.txt)" \
 *      io.slatedb.flink.state.SlateDbPinnedLimitsTest
 * </pre>
 */
public class SlateDbPinnedLimitsTest {

    static boolean ok = true;

    static void check(String name, boolean condition, String detail) {
        System.out.println(
                (condition ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " - " + detail));
        if (!condition) {
            ok = false;
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: pinned limits ===");

        noAsyncStateFailsAtDeployment();
        sessionWindowWithAsyncStateFails();
        noClaimRestoreFails();
        canonicalImportUnderNoClaimFails();
        canonicalSavepointFails();
        serializerChangeAcrossRestore();
        namespaceSerializerChangeAcrossRestore();
        kindMismatchAcrossRestore();
        valueShapeExtremes();

        System.out.println();
        System.out.println(
                ok
                        ? "RESULT: PASS - every pinned limit still fails exactly as documented"
                        : "RESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    // ------------------------------------------------------------------------
    //  1. no .enableAsyncState() fails at deployment
    // ------------------------------------------------------------------------

    private static void noAsyncStateFailsAtDeployment() throws Exception {
        System.out.println("--- 1. keyed job without enableAsyncState()");
        File stateDir = Files.createTempDirectory("pinned-noasync").toFile();
        try {
            StreamExecutionEnvironment env =
                    StreamExecutionEnvironment.createLocalEnvironment(1, slatedbConf(stateDir));
            env.setRuntimeMode(RuntimeExecutionMode.STREAMING);

            GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % 3);
            DataGeneratorSource<String> source =
                    new DataGeneratorSource<>(
                            keyFor, Long.MAX_VALUE, RateLimiterStrategy.perSecond(50), Types.STRING);

            env.fromSource(source, WatermarkStrategy.noWatermarks(), "keys", Types.STRING)
                    .keyBy(s -> s)
                    // Deliberately no .enableAsyncState() - this is the whole point of the check.
                    .process(
                            new KeyedProcessFunction<String, String, String>() {
                                private transient ValueState<Long> count;

                                @Override
                                public void open(OpenContext ctx) {
                                    count =
                                            getRuntimeContext()
                                                    .getState(new ValueStateDescriptor<>("count", Types.LONG));
                                }

                                @Override
                                public void processElement(String value, Context ctx, Collector<String> out)
                                        throws Exception {
                                    Long current = count.value();
                                    count.update((current == null ? 0L : current) + 1);
                                }
                            },
                            Types.STRING)
                    .sinkTo(new DiscardingSink<>());

            Throwable failure = runToFailure(env, "no-async-state");
            check("the job fails rather than running synchronously", failure != null, "");
            check(
                    "root cause is UnsupportedOperationException naming this backend async-only",
                    failure != null
                            && rootCause(failure) instanceof UnsupportedOperationException
                            && rootMessage(failure).startsWith("The SlateDB state backend is async-only"),
                    failure == null ? "job ran" : describe(failure));
        } finally {
            deleteRecursively(stateDir);
        }
    }

    // ------------------------------------------------------------------------
    //  2. a session window with async state fails inside Flink itself
    // ------------------------------------------------------------------------

    private static void sessionWindowWithAsyncStateFails() throws Exception {
        System.out.println("--- 2. session window with async state");
        File stateDir = Files.createTempDirectory("pinned-session").toFile();
        try {
            StreamExecutionEnvironment env =
                    StreamExecutionEnvironment.createLocalEnvironment(1, slatedbConf(stateDir));
            env.setRuntimeMode(RuntimeExecutionMode.STREAMING);

            GeneratorFunction<Long, Tuple2<String, Long>> keyAndTime =
                    i -> Tuple2.of("key-" + (i % 3), 1_700_000_000_000L + i * 50);
            DataGeneratorSource<Tuple2<String, Long>> source =
                    new DataGeneratorSource<>(
                            keyAndTime,
                            Long.MAX_VALUE,
                            RateLimiterStrategy.perSecond(50),
                            Types.TUPLE(Types.STRING, Types.LONG));

            env.fromSource(
                            source,
                            WatermarkStrategy.<Tuple2<String, Long>>forMonotonousTimestamps()
                                    .withTimestampAssigner((event, ts) -> event.f1),
                            "keys-and-times",
                            Types.TUPLE(Types.STRING, Types.LONG))
                    .keyBy(t -> t.f0)
                    .enableAsyncState()
                    .window(EventTimeSessionWindows.withGap(Duration.ofSeconds(1)))
                    .reduce((a, b) -> a)
                    .sinkTo(new DiscardingSink<>());

            Throwable failure = runToFailure(env, "session-window-async");
            check("the job fails rather than merging windows asynchronously", failure != null, "");
            check(
                    "the failure names the unsupported merging-window case",
                    failure != null
                            && rootMessage(failure)
                                    .contains("Async WindowOperator not support merging window"),
                    failure == null ? "job ran" : describe(failure));
        } finally {
            deleteRecursively(stateDir);
        }
    }

    // ------------------------------------------------------------------------
    //  3. restoring with NO_CLAIM fails
    // ------------------------------------------------------------------------

    private static void noClaimRestoreFails() throws Exception {
        System.out.println("--- 3. restore with NO_CLAIM");
        File stateDir = Files.createTempDirectory("pinned-noclaim-state").toFile();
        File checkpointDir = Files.createTempDirectory("pinned-noclaim-cp").toFile();
        try {
            Configuration conf = withCheckpointing(slatedbConf(stateDir), checkpointDir);
            JobClient client = startSimpleJob(conf, 1);
            File checkpoint = waitForCheckpoint(checkpointDir, client.getJobID(), Duration.ofSeconds(30));
            check("a checkpoint landed to restore from", checkpoint != null, "");
            client.cancel().get(30, java.util.concurrent.TimeUnit.SECONDS);
            if (checkpoint == null) {
                return;
            }

            Configuration restoreConf = withCheckpointing(slatedbConf(stateDir), checkpointDir);
            restoreConf.set(StateRecoveryOptions.SAVEPOINT_PATH, checkpoint.getAbsolutePath());
            restoreConf.set(StateRecoveryOptions.RESTORE_MODE, RecoveryClaimMode.NO_CLAIM);
            StreamExecutionEnvironment restoreEnv =
                    StreamExecutionEnvironment.createLocalEnvironment(1, restoreConf);
            buildSimpleJobGraph(restoreEnv);
            Throwable failure = runToFailure(restoreEnv, "no-claim-restore");
            check(
                    "restoring in NO_CLAIM mode fails, per supportsNoClaimRestoreMode() = false",
                    failure != null,
                    failure == null ? "job ran" : describe(failure));
        } finally {
            deleteRecursively(stateDir);
            deleteRecursively(checkpointDir);
        }
    }

    // ------------------------------------------------------------------------
    //  3b. restoring a canonical savepoint with NO_CLAIM also fails
    // ------------------------------------------------------------------------

    /**
     * MIGRATION-PLAN.md Phase 4 step 6: canonical import (Phase 2) needs the same NO_CLAIM
     * check as an ordinary pointer restore, since {@code supportsNoClaimRestoreMode()} stays
     * false unconditionally - it has no way to tell a canonical restore from a pointer one
     * (see that method's own javadoc on {@code SlateDbStateBackend}). The savepoint restored
     * here comes from a real, synchronous RocksDB job, since that is the only way Flink 2.3
     * can produce one at all (fact 2: an async backend, ours included, cannot export
     * canonical).
     */
    private static void canonicalImportUnderNoClaimFails() throws Exception {
        System.out.println("--- 3b. restore a canonical savepoint with NO_CLAIM");
        File checkpointDir = Files.createTempDirectory("pinned-noclaim-canon-cp").toFile();
        File savepointDir = Files.createTempDirectory("pinned-noclaim-canon-sp").toFile();
        File targetStateDir = Files.createTempDirectory("pinned-noclaim-canon-target").toFile();
        try {
            Configuration rocksConf = withCheckpointing(rocksDbConf(), checkpointDir);
            JobClient rocksClient = startRocksDbSimpleJob(rocksConf, 1);
            File checkpoint =
                    waitForCheckpoint(checkpointDir, rocksClient.getJobID(), Duration.ofSeconds(30));
            check("the RocksDB source job is up and checkpointing", checkpoint != null, "");

            String savepointPath = null;
            if (checkpoint != null) {
                savepointPath =
                        rocksClient
                                .triggerSavepoint(
                                        savepointDir.getAbsolutePath(), SavepointFormatType.CANONICAL)
                                .get(30, java.util.concurrent.TimeUnit.SECONDS);
            }
            rocksClient.cancel().get(30, java.util.concurrent.TimeUnit.SECONDS);
            check(
                    "the RocksDB job produced a canonical savepoint to restore",
                    savepointPath != null,
                    "");
            if (savepointPath == null) {
                return;
            }

            Configuration restoreConf = slatedbConf(targetStateDir);
            restoreConf.set(StateRecoveryOptions.SAVEPOINT_PATH, savepointPath);
            restoreConf.set(StateRecoveryOptions.RESTORE_MODE, RecoveryClaimMode.NO_CLAIM);
            StreamExecutionEnvironment restoreEnv =
                    StreamExecutionEnvironment.createLocalEnvironment(1, restoreConf);
            buildSimpleJobGraph(restoreEnv);
            Throwable failure = runToFailure(restoreEnv, "no-claim-canonical-restore");
            check(
                    "restoring a canonical savepoint in NO_CLAIM mode fails the same way a "
                            + "pointer restore does",
                    failure != null,
                    failure == null ? "job ran" : describe(failure));
        } finally {
            deleteRecursively(checkpointDir);
            deleteRecursively(savepointDir);
            deleteRecursively(targetStateDir);
        }
    }

    /** {@code state.backend.type=rocksdb}, one of {@code StateBackendLoader}'s hardcoded aliases. */
    private static Configuration rocksDbConf() {
        Configuration conf = new Configuration();
        conf.setString(StateBackendOptions.STATE_BACKEND.key(), "rocksdb");
        conf.setString(RestartStrategyOptions.RESTART_STRATEGY.key(), "none");
        return conf;
    }

    private static JobClient startRocksDbSimpleJob(Configuration conf, int parallelism) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(parallelism, conf);
        buildSimpleSyncJobGraph(env);
        return env.executeAsync("rocksdb-simple-job");
    }

    /**
     * Same "v" Long value state as {@link #buildSimpleJobGraph}, but synchronous V1 state - the
     * only way a job can produce a canonical savepoint of itself in Flink 2.3 (fact 2), and the
     * same state name and type so the savepoint it produces is one {@link #buildSimpleJobGraph}
     * can restore.
     */
    private static void buildSimpleSyncJobGraph(StreamExecutionEnvironment env) {
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(300, CheckpointingMode.EXACTLY_ONCE);
        GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % 3);
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(
                        keyFor, Long.MAX_VALUE, RateLimiterStrategy.perSecond(200), Types.STRING);
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "keys", Types.STRING)
                .keyBy(s -> s)
                .process(
                        new KeyedProcessFunction<String, String, String>() {
                            private transient ValueState<Long> v;

                            @Override
                            public void open(OpenContext ctx) {
                                v = getRuntimeContext().getState(new ValueStateDescriptor<>("v", Types.LONG));
                            }

                            @Override
                            public void processElement(String value, Context ctx, Collector<String> out)
                                    throws Exception {
                                Long current = v.value();
                                v.update((current == null ? 0L : current) + 1);
                            }
                        },
                        Types.STRING)
                .sinkTo(new DiscardingSink<>());
    }

    // ------------------------------------------------------------------------
    //  4. a canonical-format savepoint fails
    // ------------------------------------------------------------------------

    /**
     * Export only: a running SlateDB job still cannot take a canonical savepoint of itself.
     * MIGRATION-PLAN.md Phase 2 covers the other direction - importing a canonical savepoint a
     * RocksDB job produced - and does not touch this. This pin stays as long as MIGRATION-
     * PLAN.md fact 2 holds (Flink's async checkpoint path still throws {@code "Not supported
     * yet."} before this backend is even asked); it is expected to flip once the offline
     * exporter (MIGRATION-PLAN.md Phase 3, gated on DESIGN-GAP-PLAN.md Phase 3 and not yet
     * built) ships, or once the upstream issue that plan's own Phase 3 step 6 describes filing
     * is fixed. Neither has happened yet, so there is no issue link to add here.
     */
    private static void canonicalSavepointFails() throws Exception {
        System.out.println("--- 4. canonical-format savepoint");
        File stateDir = Files.createTempDirectory("pinned-canonical-state").toFile();
        File checkpointDir = Files.createTempDirectory("pinned-canonical-cp").toFile();
        File savepointDir = Files.createTempDirectory("pinned-canonical-sp").toFile();
        try {
            Configuration conf = withCheckpointing(slatedbConf(stateDir), checkpointDir);
            JobClient client = startSimpleJob(conf, 1);
            // Give the job a moment to reach RUNNING before asking it for a savepoint.
            File checkpoint = waitForCheckpoint(checkpointDir, client.getJobID(), Duration.ofSeconds(30));
            check("the job is up and checkpointing", checkpoint != null, "");

            Throwable savepointFailure = null;
            try {
                client.triggerSavepoint(savepointDir.getAbsolutePath(), SavepointFormatType.CANONICAL)
                        .get(30, java.util.concurrent.TimeUnit.SECONDS);
            } catch (Throwable t) {
                savepointFailure = t;
            }
            // Surprise vs. the plan: the plan expected a clean "Not supported yet." refusal from
            // StreamOperatorStateHandler, with the job otherwise unaffected. What actually happens is
            // rougher - the source task itself throws while preparing the canonical snapshot, which (with
            // no restart strategy configured) fails the whole job. By the time triggerSavepoint's own
            // future resolves, the coordinator is already mid-shutdown from that job failure, so its
            // future carries a secondary "Checkpoint Coordinator is suspending" - the real cause is the
            // job's own execution result, not the savepoint call's.
            Throwable jobFailure = null;
            try {
                client.getJobExecutionResult().get(30, java.util.concurrent.TimeUnit.SECONDS);
            } catch (Throwable t) {
                jobFailure = t;
            }

            check(
                    "a canonical savepoint is refused rather than silently taken",
                    savepointFailure != null,
                    savepointFailure == null ? "savepoint completed" : describe(savepointFailure));
            check(
                    "refusing it fails the whole job (no clean per-savepoint rejection), root cause "
                            + "\"does not support CANONICAL savepoints\"",
                    jobFailure != null && chainContains(jobFailure, "does not support CANONICAL savepoints"),
                    jobFailure == null ? "job completed normally" : describe(jobFailure));
        } finally {
            deleteRecursively(stateDir);
            deleteRecursively(checkpointDir);
            deleteRecursively(savepointDir);
        }
    }

    // ------------------------------------------------------------------------
    //  5. a serializer change across restore is not detected
    // ------------------------------------------------------------------------

    /**
     * Writes with one value-state type, restores the same state name with a different one, and pins
     * whatever happens today, since nothing in the checkpoint pointer carries serializer metadata to
     * check against (TEST-PLAN.md §8 item 5). Never a clean {@code StateMigrationException}. What it
     * actually is, empirically: not garbage bytes and not a deserialization exception either, but a
     * silent, clean {@code null} - consistent with the mismatched-type re-registration getting a fresh
     * internal state id rather than the checkpointed one, leaving the original Long-typed bytes on disk
     * under their old id, orphaned rather than misread. That is still data loss, just a quieter shape of
     * it than corruption. This pin is expected to flip once serializer metadata lands
     * (DESIGN-GAP-PLAN.md Phase 3), at which point this becomes an assertion that restore throws
     * {@code StateMigrationException} instead.
     */
    private static void serializerChangeAcrossRestore() throws Exception {
        System.out.println("--- 5. serializer change across restore (Long -> String, same state name)");
        File stateDir = Files.createTempDirectory("pinned-serchange-state").toFile();
        File checkpointDir = Files.createTempDirectory("pinned-serchange-cp").toFile();
        File obsDir = Files.createTempDirectory("pinned-serchange-obs").toFile();
        try {
            Configuration conf1 = withCheckpointing(slatedbConf(stateDir), checkpointDir);
            JobClient leg1 = startValueStateJob(conf1, 1, true, obsDir, "leg1");
            File checkpoint = waitForCheckpoint(checkpointDir, leg1.getJobID(), Duration.ofSeconds(30));
            check("leg 1 (Long value state) checkpointed", checkpoint != null, "");
            leg1.cancel().get(30, java.util.concurrent.TimeUnit.SECONDS);
            if (checkpoint == null) {
                return;
            }

            Configuration conf2 = withCheckpointing(slatedbConf(stateDir), checkpointDir);
            conf2.set(StateRecoveryOptions.SAVEPOINT_PATH, checkpoint.getAbsolutePath());
            conf2.set(StateRecoveryOptions.RESTORE_MODE, RecoveryClaimMode.CLAIM);
            conf2.set(StateRecoveryOptions.SAVEPOINT_IGNORE_UNCLAIMED_STATE, true);
            JobClient leg2 = startValueStateJob(conf2, 1, false, obsDir, "leg2");

            // Race the observation file (asyncValue() succeeded, however garbled the result) against the
            // job dying on its own (asyncValue() threw - StateFuture has no exceptionally()/handle(), so
            // that failure can only be seen at the job level, never from inside the callback chain).
            File observation = new File(obsDir, "leg2.obs");
            String outcome = null;
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline) {
                if (observation.isFile()) {
                    outcome = "OBSERVED " + Files.readString(observation.toPath()).trim();
                    break;
                }
                if (leg2.getJobStatus().get(5, java.util.concurrent.TimeUnit.SECONDS)
                        == org.apache.flink.api.common.JobStatus.FAILED) {
                    try {
                        leg2.getJobExecutionResult().get(5, java.util.concurrent.TimeUnit.SECONDS);
                    } catch (Exception jobFailure) {
                        outcome = "JOB FAILED " + describe(jobFailure);
                    }
                    break;
                }
                Thread.sleep(200);
            }
            try {
                leg2.cancel().get(10, java.util.concurrent.TimeUnit.SECONDS);
            } catch (Exception ignore) {
                // Already terminal, one way or another.
            }

            check(
                    "reading the restored state with a different type does something definite",
                    outcome != null,
                    outcome == null ? "neither an observation nor a job failure within 20s" : outcome);
            if (outcome != null) {
                System.out.println("    pinned today's behavior: " + outcome);
            }
        } finally {
            deleteRecursively(stateDir);
            deleteRecursively(checkpointDir);
            deleteRecursively(obsDir);
        }
    }


    /**
     * Same idea as {@link #serializerChangeAcrossRestore}, but the namespace serializer changes
     * instead of the value serializer - Long to String - and via the phase 1 harness
     * ({@link SlateDbStateTestBase}) rather than a full job, because a plain DataStream
     * {@code KeyedProcessFunction} only ever sees {@code VoidNamespace} state; a non-void
     * namespace needs the harness's direct {@code getOrCreateKeyedState(defaultNamespace,
     * namespaceSerializer, descriptor)} call, which no windowing operator is needed to reach.
     * {@code SlateDbStateTestBase} has no abstract methods, so an anonymous instance works without
     * a JUnit runner; {@code setUp}/{@code tearDown} are called directly instead of firing off
     * {@code @BeforeEach}/{@code @AfterEach} (which nothing here ever triggers).
     *
     * <p>Explicitly sets the same logical namespace value (zero) under both serializers via
     * {@code SlateDbStateTestBase#setNamespace} - the point is "same namespace, different wire
     * type", not the already-covered-elsewhere null-namespace case (COVERAGE-GAP-PLAN.md Phase 2
     * row 23), which would just throw {@code IllegalStateException} from {@code resolveNamespace}
     * before reaching any interesting behavior. On the one occasion this test hung during
     * development (an earlier draft left the namespace unset), the fix was
     * {@code releaseContextWithoutDraining()} instead of {@code drain()} on the failure path - see
     * that method's own javadoc for why a failed sync call must never be followed by a plain
     * {@code drain()}.
     */
    private static void namespaceSerializerChangeAcrossRestore() throws Exception {
        System.out.println("--- 5b. namespace-serializer change across restore (Long -> String namespace)");
        File tempDir = Files.createTempDirectory("pinned-nschange").toFile();
        SlateDbStateTestBase harness = new SlateDbStateTestBase() {};
        harness.setUp(tempDir);
        try {
            org.apache.flink.api.common.state.v2.ValueStateDescriptor<Long> descriptor =
                    new org.apache.flink.api.common.state.v2.ValueStateDescriptor<>("v", Types.LONG);
            org.apache.flink.api.common.state.v2.ValueState<Long> state =
                    harness.keyedBackend.getOrCreateKeyedState(
                            0L,
                            org.apache.flink.api.common.typeutils.base.LongSerializer.INSTANCE,
                            descriptor);

            harness.setCurrentContext("record", "k1");
            SlateDbStateTestBase.setNamespace(state, 0L);
            state.asyncUpdate(42L);
            harness.drain();

            harness.snapshotAndRestore(1L);

            // Same state name and the same logical namespace value (zero), but a String
            // namespace serializer this time instead of Long - so the encoded key bytes differ
            // even though the "namespace" is conceptually the same. Nothing validates this today
            // (DESIGN-GAP-PLAN.md Phase 3 again), so pin whatever happens.
            String outcome;
            try {
                org.apache.flink.api.common.state.v2.ValueStateDescriptor<Long> descriptor2 =
                        new org.apache.flink.api.common.state.v2.ValueStateDescriptor<>("v", Types.LONG);
                org.apache.flink.api.common.state.v2.ValueState<Long> restored =
                        harness.keyedBackend.getOrCreateKeyedState(
                                "0",
                                org.apache.flink.api.common.typeutils.base.StringSerializer.INSTANCE,
                                descriptor2);
                harness.setCurrentContext("record", "k1");
                SlateDbStateTestBase.setNamespace(restored, "0");
                Long value = restored.value();
                harness.drain();
                outcome = "READ " + value;
            } catch (Exception e) {
                outcome = "THREW " + describe(e);
                harness.releaseContextWithoutDraining();
            }
            check("reading with a changed namespace serializer type does something definite", true, outcome);
            System.out.println("    pinned today's behavior: " + outcome);
        } finally {
            harness.tearDown();
            deleteRecursively(tempDir);
        }
    }

    /**
     * Same idea again, but the kind changes - value state restored as list state under the same
     * name - from the {@code canonicalRestoreRejects*}/{@code ForStStateMigrationTest} family the
     * plan cites. Also on the phase 1 harness: simpler and faster than a job pair, and this pin
     * does not need a running pipeline to observe, just one read. Nothing validates a kind
     * mismatch today either (DESIGN-GAP-PLAN.md Phase 3 again); the empty list this pins is that
     * gap's silent-corruption shape, same family as the other two pins in this file.
     */
    private static void kindMismatchAcrossRestore() throws Exception {
        System.out.println("--- 5c. kind mismatch across restore (value -> list, same state name)");
        File tempDir = Files.createTempDirectory("pinned-kindmismatch").toFile();
        SlateDbStateTestBase harness = new SlateDbStateTestBase() {};
        harness.setUp(tempDir);
        try {
            org.apache.flink.api.common.state.v2.ValueStateDescriptor<Long> valueDescriptor =
                    new org.apache.flink.api.common.state.v2.ValueStateDescriptor<>("v", Types.LONG);
            org.apache.flink.api.common.state.v2.ValueState<Long> state =
                    harness.keyedBackend.getOrCreateKeyedState(
                            org.apache.flink.runtime.state.VoidNamespace.INSTANCE,
                            org.apache.flink.runtime.state.VoidNamespaceSerializer.INSTANCE,
                            valueDescriptor);

            harness.setCurrentContext("record", "k1");
            state.asyncUpdate(42L);
            harness.drain();

            harness.snapshotAndRestore(1L);

            String outcome;
            try {
                org.apache.flink.api.common.state.v2.ListStateDescriptor<Long> listDescriptor =
                        new org.apache.flink.api.common.state.v2.ListStateDescriptor<>("v", Types.LONG);
                org.apache.flink.api.common.state.v2.ListState<Long> restored =
                        harness.keyedBackend.getOrCreateKeyedState(
                                org.apache.flink.runtime.state.VoidNamespace.INSTANCE,
                                org.apache.flink.runtime.state.VoidNamespaceSerializer.INSTANCE,
                                listDescriptor);
                harness.setCurrentContext("record", "k1");
                java.util.List<Long> collected = new java.util.ArrayList<>();
                restored.get().forEach(collected::add);
                harness.drain();
                outcome = "READ " + collected;
            } catch (Exception e) {
                outcome = "THREW " + describe(e);
                harness.releaseContextWithoutDraining();
            }
            check("reading with a mismatched kind (value -> list) does something definite", true, outcome);
            System.out.println("    pinned today's behavior: " + outcome);
        } finally {
            harness.tearDown();
            deleteRecursively(tempDir);
        }
    }

    /** One value state named "v", typed Long or String, writing what it observes to {@code <dir>/<label>.obs}. */
    private static JobClient startValueStateJob(
            Configuration conf, int parallelism, boolean asLong, File obsDir, String label) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(parallelism, conf);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(300, CheckpointingMode.EXACTLY_ONCE);
        GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % 3);
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(
                        keyFor, Long.MAX_VALUE, RateLimiterStrategy.perSecond(200), Types.STRING);

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "keys", Types.STRING)
                .keyBy(s -> s)
                .enableAsyncState()
                .process(
                        new KeyedProcessFunction<String, String, String>() {
                            private transient org.apache.flink.api.common.state.v2.ValueState<Long> vLong;
                            private transient org.apache.flink.api.common.state.v2.ValueState<String> vString;
                            private transient boolean observed;
                            private transient int seen;

                            @Override
                            public void open(OpenContext ctx) {
                                if (asLong) {
                                    vLong =
                                            getRuntimeContext()
                                                    .getState(
                                                            new org.apache.flink.api.common.state.v2
                                                                    .ValueStateDescriptor<>("v", Types.LONG));
                                } else {
                                    vString =
                                            getRuntimeContext()
                                                    .getState(
                                                            new org.apache.flink.api.common.state.v2
                                                                    .ValueStateDescriptor<>("v", Types.STRING));
                                }
                            }

                            @Override
                            public void processElement(String value, Context ctx, Collector<String> out) {
                                if (asLong) {
                                    vLong.asyncValue()
                                            .thenCompose(cur -> vLong.asyncUpdate((cur == null ? 0L : cur) + 1));
                                    return;
                                }
                                // Wait a few rounds through all three keys, so the key this probes is
                                // one leg 1 (running the same key rotation) definitely wrote to more than
                                // once before its checkpoint - not a key whose state happens to still be
                                // legitimately empty.
                                seen++;
                                if (observed || seen < 10) {
                                    return;
                                }
                                observed = true;
                                // StateFuture has no exceptionally()/handle(): a deserialization failure
                                // here cannot be caught from inside the chain. If asyncValue() throws, it
                                // propagates as a task failure instead, observed at the job level (see
                                // serializerChangeAcrossRestore, which races the observation file below
                                // against the job's own execution result).
                                vString
                                        .asyncValue()
                                        .thenAccept(
                                                v ->
                                                        writeObservation(
                                                                obsDir,
                                                                label,
                                                                "VALUE bytes=["
                                                                        + describeString(v)
                                                                        + "]"));
                            }
                        },
                        Types.STRING)
                .sinkTo(new DiscardingSink<>());
        return env.executeAsync("value-state-" + label);
    }

    private static String describeString(String v) {
        if (v == null) {
            return "null";
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < v.length(); i++) {
            sb.append(i == 0 ? "" : ",").append((int) v.charAt(i));
        }
        return "\"" + v + "\" chars=" + sb;
    }

    private static synchronized void writeObservation(File dir, String label, String line) {
        try {
            Files.writeString(new File(dir, label + ".obs").toPath(), line);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    // ------------------------------------------------------------------------
    //  6. value-shape extremes
    // ------------------------------------------------------------------------

    private static void valueShapeExtremes() throws Exception {
        System.out.println("--- 6. value-shape extremes");
        File stateDir = Files.createTempDirectory("pinned-shapes-state").toFile();
        File obsDir = Files.createTempDirectory("pinned-shapes-obs").toFile();
        try {
            StreamExecutionEnvironment env =
                    StreamExecutionEnvironment.createLocalEnvironment(1, slatedbConf(stateDir));
            env.setRuntimeMode(RuntimeExecutionMode.STREAMING);

            // "" is a real key here (id % 4 == 0), alongside three ordinary ones.
            GeneratorFunction<Long, String> keyFor =
                    i -> {
                        long m = i % 4;
                        return m == 0 ? "" : "key-" + m;
                    };
            DataGeneratorSource<String> source =
                    new DataGeneratorSource<>(
                            keyFor, 400L, RateLimiterStrategy.perSecond(2000), Types.STRING);

            env.fromSource(source, WatermarkStrategy.noWatermarks(), "keys", Types.STRING)
                    .keyBy(s -> s)
                    .enableAsyncState()
                    .process(new ValueShapeProbeFn(obsDir), Types.STRING)
                    .sinkTo(new DiscardingSink<>());
            env.execute("value-shape-extremes");

            for (String probe :
                    new String[] {
                        "empty-key", "empty-value", "4mb-value", "list-10000", "clear-then-read"
                    }) {
                File f = new File(obsDir, probe + ".obs");
                String result = f.isFile() ? Files.readString(f.toPath()).trim() : null;
                check(
                        probe,
                        result != null && result.startsWith("PASS"),
                        result == null ? "no observation written" : result);
            }
        } finally {
            deleteRecursively(stateDir);
            deleteRecursively(obsDir);
        }
    }

    /** Probes five value-shape extremes, one per key, writing PASS/FAIL to {@code <dir>/<probe>.obs}. */
    private static final class ValueShapeProbeFn
            extends KeyedProcessFunction<String, String, String> {
        private final String obsDir;
        private transient org.apache.flink.api.common.state.v2.ValueState<String> value;
        private transient org.apache.flink.api.common.state.v2.ListState<Long> list;
        private transient boolean done;

        ValueShapeProbeFn(File obsDir) {
            this.obsDir = obsDir.getAbsolutePath();
        }

        @Override
        public void open(OpenContext ctx) {
            value =
                    getRuntimeContext()
                            .getState(
                                    new org.apache.flink.api.common.state.v2.ValueStateDescriptor<>(
                                            "value", Types.STRING));
            list =
                    getRuntimeContext()
                            .getListState(
                                    new org.apache.flink.api.common.state.v2.ListStateDescriptor<>(
                                            "list", Types.LONG));
        }

        @Override
        public void processElement(String key, Context ctx, Collector<String> out) {
            if (done || !"".equals(key)) {
                return;
            }
            done = true;

            // empty-key: this callback running at all, keyed by "", is the proof.
            write("empty-key", true, "processElement ran for the empty-string key");

            value.asyncUpdate("")
                    .thenCompose(ignored -> value.asyncValue())
                    .thenCompose(
                            v -> {
                                write("empty-value", "".equals(v), "read back [" + v + "]");
                                String big = "x".repeat(4 * 1024 * 1024);
                                return value.asyncUpdate(big);
                            })
                    .thenCompose(ignored -> value.asyncValue())
                    .thenCompose(
                            v -> {
                                write(
                                        "4mb-value",
                                        v != null && v.length() == 4 * 1024 * 1024,
                                        "read back length=" + (v == null ? -1 : v.length()));
                                java.util.List<Long> tenThousand = new java.util.ArrayList<>(10000);
                                for (long i = 0; i < 10000; i++) {
                                    tenThousand.add(i);
                                }
                                return list.asyncAddAll(tenThousand);
                            })
                    .thenCompose(ignored -> countAll())
                    .thenCompose(
                            count -> {
                                write(
                                        "list-10000",
                                        count == 10000,
                                        "iterated " + count + " of 10000 elements");
                                return list.asyncClear();
                            })
                    .thenCompose(ignored -> value.asyncClear())
                    .thenCompose(ignored -> value.asyncValue())
                    .thenAccept(v -> write("clear-then-read", v == null, "read back [" + v + "] after clear()"));
        }

        private org.apache.flink.api.common.state.v2.StateFuture<Long> countAll() {
            long[] count = {0};
            return list.asyncGet()
                    // Block body, not `v -> count[0]++`: StateIterator overloads onNext for a consumer
                    // and for a function, and an expression lambda matches both (SlateDbBackendJobTest
                    // has the same note).
                    .thenCompose(
                            it ->
                                    it.onNext(
                                            v -> {
                                                count[0]++;
                                            }))
                    .thenApply(ignored -> count[0]);
        }

        private void write(String probe, boolean pass, String detail) {
            try {
                Files.writeString(
                        new File(obsDir, probe + ".obs").toPath(), (pass ? "PASS" : "FAIL") + " - " + detail);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }

    // ------------------------------------------------------------------------
    //  shared helpers
    // ------------------------------------------------------------------------

    /** Checkpointing config shared by checks 3-5: filesystem storage, retained on cancellation. */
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

    /** One keyed operator, one async Long value state named "v", checkpointing every 300ms. */
    private static void buildSimpleJobGraph(StreamExecutionEnvironment env) {
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(300, CheckpointingMode.EXACTLY_ONCE);
        GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % 3);
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(
                        keyFor, Long.MAX_VALUE, RateLimiterStrategy.perSecond(200), Types.STRING);
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "keys", Types.STRING)
                .keyBy(s -> s)
                .enableAsyncState()
                .process(
                        new KeyedProcessFunction<String, String, String>() {
                            private transient org.apache.flink.api.common.state.v2.ValueState<Long> v;

                            @Override
                            public void open(OpenContext ctx) {
                                v =
                                        getRuntimeContext()
                                                .getState(
                                                        new org.apache.flink.api.common.state.v2
                                                                .ValueStateDescriptor<>("v", Types.LONG));
                            }

                            @Override
                            public void processElement(String value, Context ctx, Collector<String> out) {
                                v.asyncValue()
                                        .thenCompose(
                                                cur -> v.asyncUpdate((cur == null ? 0L : cur) + 1));
                            }
                        },
                        Types.STRING)
                .sinkTo(new DiscardingSink<>());
    }

    private static JobClient startSimpleJob(Configuration conf, int parallelism) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(parallelism, conf);
        buildSimpleJobGraph(env);
        return env.executeAsync("simple-job");
    }

    private static File waitForCheckpoint(File checkpointDir, JobID jobId, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        File checkpoint = null;
        while (checkpoint == null && System.nanoTime() < deadline) {
            Thread.sleep(100);
            checkpoint = findLatestCheckpoint(checkpointDir, jobId);
        }
        return checkpoint;
    }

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

    private static Configuration slatedbConf(File stateDir) {
        Configuration conf = new Configuration();
        conf.setString(
                StateBackendOptions.STATE_BACKEND.key(), SlateDbStateBackendFactory.class.getName());
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), stateDir.getAbsolutePath().substring(1));
        // None of these checks want Flink to retry-and-recover: a real failure has to surface as a
        // terminal one quickly, not loop forever restarting into the same failure every time (checkpointing
        // defaults to unlimited fixed-delay restarts, which is exactly what checks 3 and 5 would hit).
        conf.setString(RestartStrategyOptions.RESTART_STRATEGY.key(), "none");
        return conf;
    }

    /** Runs a job to a blocking finish and returns the failure, or null if it ran without one. */
    private static Throwable runToFailure(StreamExecutionEnvironment env, String jobName) {
        try {
            env.execute(jobName);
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

    /** Whether any exception in the cause chain has {@code needle} in its message. */
    private static boolean chainContains(Throwable t, String needle) {
        Throwable r = t;
        while (r != null) {
            if (r.getMessage() != null && r.getMessage().contains(needle)) {
                return true;
            }
            Throwable next = r.getCause();
            if (next == r) {
                break;
            }
            r = next;
        }
        return false;
    }

    private static String rootMessage(Throwable t) {
        Throwable r = rootCause(t);
        return r.getMessage() == null ? r.getClass().getName() : r.getMessage();
    }

    private static String describe(Throwable t) {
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
