package io.slatedb.flink.state;

import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.asyncprocessing.EpochManager;
import org.apache.flink.runtime.asyncprocessing.RecordContext;
import org.apache.flink.runtime.asyncprocessing.StateExecutionController;
import org.apache.flink.runtime.asyncprocessing.declare.DeclarationManager;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.operators.testutils.MockEnvironment;
import org.apache.flink.runtime.state.CheckpointStorageAccess;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyedStateBackendParametersImpl;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.SnapshotResult;
import org.apache.flink.runtime.state.filesystem.FsCheckpointStorageAccess;
import org.apache.flink.runtime.state.ttl.TtlTimeProvider;
import org.apache.flink.runtime.state.v2.AbstractKeyedState;
import org.apache.flink.runtime.util.TestingTaskManagerRuntimeInfo;
import org.apache.flink.streaming.runtime.tasks.StreamTaskActionExecutor;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxExecutorImpl;
import org.apache.flink.streaming.runtime.tasks.mailbox.TaskMailboxImpl;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.util.Collection;
import java.util.Collections;

/**
 * Drives a real {@link SlateDbKeyedStateBackend} without a MiniCluster, the way {@code
 * ForStStateTestBase} drives ForSt's (COVERAGE-GAP-PLAN.md Phase 1): a {@link
 * StateExecutionController} wired with an immediate-execution mailbox, so a request completes
 * synchronously enough for a JUnit test to assert against without its own thread-sync machinery.
 *
 * <p>Subclasses get a fresh {@link #keyedBackend} per test, one key group, {@code String} keys. Call
 * {@link #setCurrentContext} before touching any state and {@link #drain} after, matching every
 * ForSt test that uses this pattern.
 */
public abstract class SlateDbStateTestBase {

    protected SlateDbKeyedStateBackend<String> keyedBackend;
    protected StateExecutionController<String> aec;
    protected MailboxExecutor mailboxExecutor;
    protected RecordContext<String> context;
    protected MockEnvironment env;
    protected File stateDir;

    @BeforeEach
    void setUp(@TempDir File temporaryFolder) throws Exception {
        stateDir = temporaryFolder;
        env = mockEnvironment(temporaryFolder);
        keyedBackend = createBackend(env, Collections.emptyList());
        wireExecutionController();
    }

    @AfterEach
    void tearDown() throws Exception {
        keyedBackend.close();
    }

    protected void wireExecutionController() {
        mailboxExecutor =
                new MailboxExecutorImpl(new TaskMailboxImpl(), 0, StreamTaskActionExecutor.IMMEDIATE);
        aec =
                new StateExecutionController<>(
                        mailboxExecutor,
                        (a, b) -> {},
                        keyedBackend.createStateExecutor(),
                        new DeclarationManager(),
                        EpochManager.ParallelMode.SERIAL_BETWEEN_EPOCH,
                        1,
                        100,
                        0,
                        1,
                        null,
                        null);
        keyedBackend.setup(aec);
    }

    /** Builds a fresh backend at this test's operator path, restoring from {@code stateHandles} if any. */
    @SuppressWarnings("unchecked")
    protected SlateDbKeyedStateBackend<String> createBackend(
            MockEnvironment forEnv, Collection<KeyedStateHandle> stateHandles) throws Exception {
        Configuration conf = new Configuration();
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        // file:///, so the path is the absolute path minus its leading slash - TEST-PLAN.md §3 rule 5,
        // the same idiom every other test in this module uses.
        conf.setString(SlateDbOptions.ROOT_PATH.key(), stateDir.getAbsolutePath().substring(1));
        configureBackend(conf);
        SlateDbStateBackend backend =
                new SlateDbStateBackend().configure(conf, getClass().getClassLoader());

        return (SlateDbKeyedStateBackend<String>)
                backend.createAsyncKeyedStateBackend(
                        new KeyedStateBackendParametersImpl<>(
                                forEnv,
                                forEnv.getJobID(),
                                "test_op",
                                StringSerializer.INSTANCE,
                                1,
                                new KeyGroupRange(0, 0),
                                forEnv.getTaskKvStateRegistry(),
                                ttlTimeProvider(),
                                new UnregisteredMetricsGroup(),
                                (name, value) -> {},
                                stateHandles,
                                new CloseableRegistry(),
                                1.0));
    }

    /**
     * Override to pass extra {@code state.backend.slatedb.settings.*} keys (e.g. a small
     * {@code l0_sst_size_bytes} to force flushes mid-test) before the backend builds. No-op by
     * default.
     */
    protected void configureBackend(Configuration conf) {}

    /**
     * Override to inject a {@link ManualTtlTimeProvider} (or any other clock) instead of real
     * wall-clock time. {@code TtlTimeProvider.DEFAULT} by default, so every existing test that
     * does not care about TTL is unaffected. COVERAGE-GAP-PLAN.md Phase 6 item 1: TTL cases need
     * a clock the test controls, not one that requires sleeping for real milliseconds.
     */
    protected TtlTimeProvider ttlTimeProvider() {
        return TtlTimeProvider.DEFAULT;
    }

    /**
     * A {@link TtlTimeProvider} the test advances explicitly rather than one driven by the wall
     * clock - the same idea as ForSt's {@code manualTtlTimeProviderForTests}, since neither this
     * module nor its Flink version exposes that helper directly.
     */
    protected static final class ManualTtlTimeProvider implements TtlTimeProvider {
        private long now;

        @Override
        public long currentTimestamp() {
            return now;
        }

        void set(long timestamp) {
            now = timestamp;
        }

        void advance(long millis) {
            now += millis;
        }
    }

    protected static MockEnvironment mockEnvironment(File tempDir) throws IOException {
        FileSystem.initialize(new Configuration(), null);
        MockEnvironment env =
                MockEnvironment.builder()
                        .setUserCodeClassLoader(SlateDbStateTestBase.class.getClassLoader())
                        .setTaskManagerRuntimeInfo(
                                new TestingTaskManagerRuntimeInfo(new Configuration(), tempDir))
                        .build();
        CheckpointStorageAccess checkpointStorageAccess =
                new FsCheckpointStorageAccess(
                        new Path(tempDir.getPath(), "checkpoint"), null, env.getJobID(), 1024, 4096);
        env.setCheckpointStorageAccess(checkpointStorageAccess);
        return env;
    }

    protected void setCurrentContext(Object record, String key) {
        context = aec.buildContext(record, key);
        context.retain();
        aec.setCurrentContext(context);
    }

    protected void drain() {
        context.release();
        aec.drainInflightRecords(0);
    }

    /**
     * Releases the current context without draining - for the one case where {@link #drain} hangs
     * forever: right after a <b>sync</b> call that failed inside this backend's own read/write-phase
     * processing (a real {@code IOException}/{@code RuntimeException} from the executor, not an
     * exception Flink's own {@code AbstractXxxState} classes raise before ever dispatching a
     * request). Such a call reaches {@code AsyncExecutionController#insertActiveBuffer} ->
     * {@code SlateDbStateExecutor#executeRequestSync}, which fails the request's own single-request
     * batch and returns, but never sends whatever completion signal {@code drainInflightRecords}'s
     * {@code waitForNewMails} is waiting on - so it blocks forever (found via COVERAGE-GAP-PLAN.md
     * Phase 2's list-addAll-with-null-element case; confirmed with a thread dump, not guessed).
     *
     * <p>COVERAGE-FOLLOWUP-PLAN.md Phase 5 pinned the exact mechanism, with a repro that never
     * touches SlateDB: stock Flink 2.3.0, {@code AsyncExecutionController} plus a hand-written
     * {@code AsyncExecutor} that fails a request the same two-part way {@code SlateDbStateExecutor}
     * does. {@code AsyncFutureImpl#completeExceptionally} never completes the future's own
     * {@code CompletableFuture} and never fires {@code postComplete} - it only forwards the
     * exception to the controller's exception handler. {@code ContextAsyncFutureImpl}'s
     * constructor-time retain on the {@link RecordContext} is therefore never released,
     * {@code inFlightRecordNum} never drops, and {@code drainInflightRecords} polls forever. A
     * control run of the same repro, executor succeeding instead of failing, returns in under a
     * millisecond - the hang is specific to the exceptional path, not the wiring around it.
     * Flink's own {@code ForStStateExecutor} completes a failed request's future
     * ({@code ForStDBGetRequest}, {@code ForStDBPutRequest}) through the identical two-argument
     * {@code completeExceptionally}, so this is not a SlateDB defect and not backend-specific at
     * all.
     *
     * <p>Why production never hits it: {@code AbstractAsyncStateStreamOperatorV2} wires this same
     * handler to {@code environment.failExternally}, so a real task dies on the first such failure,
     * well before anything calls {@code drainInflightRecords} again. Only a harness built outside a
     * real task, with a no-op handler for speed - this class's own wiring - can reach the hang. Not
     * filed upstream: {@code completeExceptionally}'s own javadoc already says the runtime, not the
     * future, is what acts on the exception, so the behavior matches its contract even though the
     * contract reads more like an ordinary completion than it behaves.
     */
    protected void releaseContextWithoutDraining() {
        context.release();
    }

    /**
     * Every SlateDb state class extends {@link AbstractKeyedState}, which is where {@code
     * setCurrentNamespace} lives; the raw cast is what every ForSt test that needs this does too
     * ({@code ForStStateMigrationTest}, {@code ForStListStateTest}).
     */
    @SuppressWarnings({"unchecked", "rawtypes"})
    protected static void setNamespace(Object state, Object namespace) {
        ((AbstractKeyedState) state).setCurrentNamespace(namespace);
    }

    /**
     * Snapshots the current backend, confirms the checkpoint, closes it, and replaces {@link
     * #keyedBackend} with a fresh one restored from the resulting handle at the same operator path.
     * Rebuilds {@link #aec} too, since the old one is wired to the closed backend's executor.
     */
    protected SlateDbKeyedStateBackend<String> snapshotAndRestore(long checkpointId) throws Exception {
        SnapshotResult<KeyedStateHandle> result =
                keyedBackend
                        .snapshot(
                                checkpointId,
                                checkpointId,
                                null,
                                CheckpointOptions.forCheckpointWithDefaultLocation())
                        .get();
        KeyedStateHandle handle = result.getJobManagerOwnedSnapshot();
        keyedBackend.notifyCheckpointComplete(checkpointId);
        return restoreFrom(handle);
    }

    /**
     * Closes {@link #keyedBackend} and replaces it with a fresh one restored from {@code handle} at
     * the same operator path, rewiring {@link #aec}. Unlike {@link #snapshotAndRestore}, this takes
     * an already-captured handle rather than snapshotting the current backend first - for verifying
     * a specific earlier checkpoint (including one that should fail to restore, e.g. an aborted or
     * subsumed one) after the backend has moved on.
     */
    protected SlateDbKeyedStateBackend<String> restoreFrom(KeyedStateHandle handle) throws Exception {
        keyedBackend.close();
        keyedBackend = createBackend(env, Collections.singletonList(handle));
        wireExecutionController();
        return keyedBackend;
    }
}
