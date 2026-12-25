package io.slatedb.flink.state;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.operators.MailboxExecutor;
import org.apache.flink.api.common.state.v2.AggregatingState;
import org.apache.flink.api.common.state.v2.AggregatingStateDescriptor;
import org.apache.flink.api.common.state.v2.ListState;
import org.apache.flink.api.common.state.v2.ListStateDescriptor;
import org.apache.flink.api.common.state.v2.MapState;
import org.apache.flink.api.common.state.v2.MapStateDescriptor;
import org.apache.flink.api.common.state.v2.ReducingState;
import org.apache.flink.api.common.state.v2.ReducingStateDescriptor;
import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.state.v2.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.asyncprocessing.EpochManager;
import org.apache.flink.runtime.asyncprocessing.RecordContext;
import org.apache.flink.runtime.asyncprocessing.StateExecutionController;
import org.apache.flink.runtime.asyncprocessing.declare.DeclarationManager;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.checkpoint.SavepointType;
import org.apache.flink.runtime.operators.testutils.MockEnvironment;
import org.apache.flink.runtime.operators.testutils.MockEnvironmentBuilder;
import org.apache.flink.runtime.state.AbstractKeyedStateBackend;
import org.apache.flink.runtime.state.CheckpointStorageLocationReference;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.runtime.state.KeyGroupRangeOffsets;
import org.apache.flink.runtime.state.KeyGroupedInternalPriorityQueue;
import org.apache.flink.runtime.state.KeyGroupsSavepointStateHandle;
import org.apache.flink.runtime.state.KeyGroupsStateHandle;
import org.apache.flink.runtime.state.KeyedStateBackendParametersImpl;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.SnapshotResult;
import org.apache.flink.runtime.state.TestTaskStateManagerBuilder;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.runtime.state.memory.ByteStreamStateHandle;
import org.apache.flink.runtime.state.memory.MemCheckpointStreamFactory;
import org.apache.flink.runtime.state.ttl.TtlTimeProvider;
import org.apache.flink.runtime.util.TestingTaskManagerRuntimeInfo;
import org.apache.flink.state.rocksdb.EmbeddedRocksDBStateBackend;
import org.apache.flink.state.rocksdb.RocksDBOptions;
import org.apache.flink.streaming.api.operators.StreamOperatorStateHandler;
import org.apache.flink.streaming.api.operators.TimerHeapInternalTimer;
import org.apache.flink.streaming.api.operators.TimerSerializer;
import org.apache.flink.streaming.runtime.tasks.StreamTaskActionExecutor;
import org.apache.flink.streaming.runtime.tasks.mailbox.MailboxExecutorImpl;
import org.apache.flink.streaming.runtime.tasks.mailbox.TaskMailboxImpl;
import org.apache.flink.util.FlinkRuntimeException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.RunnableFuture;

/**
 * MIGRATION-PLAN.md Phase 4 step 2: a RocksDB job's canonical savepoint, restored into SlateDB.
 * No MiniCluster. Builds an {@link EmbeddedRocksDBStateBackend} directly, drives its sync
 * savepoint path by hand ({@link StreamOperatorStateHandler#prepareCanonicalSavepoint}), and hands
 * the resulting {@link KeyGroupsSavepointStateHandle} straight to {@link SlateDbStateBackend}.
 * Modeled on Cobble's {@code CobbleCanonicalCrossBackendTest}, adjusted for this backend's async-
 * only restore path (SlateDB state is read through {@code v2} state and a {@link
 * StateExecutionController}, the same harness {@link SlateDbStateTestBase} wires, generalized
 * here to more than one key group and to {@code Integer} keys since the RocksDB source side and
 * the scale-in leg both need that).
 */
class SlateDbCanonicalCrossBackendTest {

    private static final int NUM_KEY_GROUPS = 16;
    private static final KeyGroupRange FULL_RANGE = KeyGroupRange.of(0, NUM_KEY_GROUPS - 1);
    private static final String TIMER_SERVICE_NAME = "cross-backend-timers";
    private static final String ET_QUEUE = "_timer_state/event_" + TIMER_SERVICE_NAME;
    private static final AggregateFunction<Integer, Long, String> SUM = new SumAggregator();

    // =====================================================================================
    //  RocksDB -> SlateDB: all 5 state kinds, 2 keys x 2 namespaces, present-null map row
    // =====================================================================================

    @Test
    void rocksDbSavepointRestoresIntoSlateDbAllKinds(@TempDir File tempDir) throws Exception {
        int key1 = findKeyForGroup(3);
        int key2 = findKeyForGroup(10);

        KeyedStateHandle savepoint = createAllKindsSavepoint(new File(tempDir, "seed"), key1, key2);

        try (SlateDbTarget target =
                createSlateDbTarget(new File(tempDir, "target"), Collections.singletonList(savepoint))) {
            assertAllKindsPresent(
                    target,
                    key1,
                    "ns-a",
                    "value-k1-ns-a",
                    Arrays.asList("k1-a-left", "k1-a-right"),
                    "k1-a",
                    "map-k1-a",
                    "k1-null",
                    3,
                    "sum=7");
            assertAllKindsPresent(
                    target,
                    key1,
                    "ns-b",
                    "value-k1-ns-b",
                    Collections.singletonList("k1-b-only"),
                    "k1-b",
                    "map-k1-b",
                    null,
                    5,
                    "sum=11");
            assertAllKindsPresent(
                    target,
                    key2,
                    "ns-a",
                    "value-k2-ns-a",
                    Arrays.asList("k2-a-left", "k2-a-right"),
                    "k2-a",
                    "map-k2-a",
                    "k2-null",
                    30,
                    "sum=70");

            // A live RocksDB backend only ever writes exactly 1 byte for a null map value (proved
            // byte-identical to ours in SlateDbCanonicalFormatVectorsTest), so a real savepoint in
            // this Flink version never actually carries trailing bytes after the marker. Phase 2
            // step 4 still asks the import path to tolerate that shape, since real-world savepoints
            // have carried stray bytes there before. Nothing to fix: SlateDbMapState#deserializeValue
            // returns as soon as it reads a true isNull flag, so anything after that byte is never
            // touched, verified directly here since a live backend cannot produce the input.
            @SuppressWarnings("unchecked")
            SlateDbMapTable<String, String> probe =
                    (SlateDbMapTable<String, String>)
                            target.backend.getOrCreateKeyedState(
                                    "ns-a",
                                    StringSerializer.INSTANCE,
                                    new MapStateDescriptor<>(
                                            "trailing-bytes-probe",
                                            StringSerializer.INSTANCE,
                                            StringSerializer.INSTANCE));
            assertThat(probe.deserializeValue(new byte[] {1, 0x7F, 0x00, 0x42})).isNull();
        }
    }

    // =====================================================================================
    //  RocksDB -> SlateDB: timers, read back through create()
    // =====================================================================================

    @Test
    void rocksDbTimerSavepointRestoresIntoSlateDbViaCreate(@TempDir File tempDir) throws Exception {
        int keyA = findKeyForGroup(3);
        int keyB = findKeyForGroup(7);

        KeyedStateHandle savepoint = createTimerSavepoint(new File(tempDir, "seed"), keyA, keyB);

        try (SlateDbTarget target =
                createSlateDbTarget(new File(tempDir, "target"), Collections.singletonList(savepoint))) {
            @SuppressWarnings("unchecked")
            KeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<Integer, VoidNamespace>> queue =
                    (KeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<Integer, VoidNamespace>>)
                            target.backend.create(
                                    ET_QUEUE,
                                    new TimerSerializer<>(
                                            IntSerializer.INSTANCE, VoidNamespaceSerializer.INSTANCE));

            List<TimerHeapInternalTimer<Integer, VoidNamespace>> timers = new ArrayList<>();
            TimerHeapInternalTimer<Integer, VoidNamespace> timer;
            while ((timer = queue.poll()) != null) {
                timers.add(timer);
            }

            assertThat(timers).hasSize(2);
            assertThat(timers.get(0).getTimestamp()).isEqualTo(100L);
            assertThat(timers.get(0).getKey()).isEqualTo(keyA);
            assertThat(timers.get(1).getTimestamp()).isEqualTo(200L);
            assertThat(timers.get(1).getKey()).isEqualTo(keyB);
        }
    }

    // =====================================================================================
    //  RocksDB -> SlateDB: scale-in, two intersected handles restored into one backend
    // =====================================================================================

    @Test
    void rocksDbSavepointScaleInTwoHandlesIntoOneSlateDbBackend(@TempDir File tempDir) throws Exception {
        int keyLeft = findKeyForGroup(2);
        int keyRight = findKeyForGroup(10);

        KeyedStateHandle savepoint =
                createAllKindsSavepoint(new File(tempDir, "seed"), keyLeft, keyRight);
        KeyGroupsSavepointStateHandle canonical = (KeyGroupsSavepointStateHandle) savepoint;
        KeyedStateHandle half1 = canonical.getIntersection(KeyGroupRange.of(0, 7));
        KeyedStateHandle half2 = canonical.getIntersection(KeyGroupRange.of(8, NUM_KEY_GROUPS - 1));

        try (SlateDbTarget target =
                createSlateDbTarget(new File(tempDir, "target"), Arrays.asList(half1, half2))) {
            assertAllKindsPresent(
                    target,
                    keyLeft,
                    "ns-a",
                    "value-k1-ns-a",
                    Arrays.asList("k1-a-left", "k1-a-right"),
                    "k1-a",
                    "map-k1-a",
                    "k1-null",
                    3,
                    "sum=7");
            assertAllKindsPresent(
                    target,
                    keyRight,
                    "ns-a",
                    "value-k2-ns-a",
                    Arrays.asList("k2-a-left", "k2-a-right"),
                    "k2-a",
                    "map-k2-a",
                    "k2-null",
                    30,
                    "sum=70");
        }
    }

    // =====================================================================================
    //  isCanonicalRestore: rejects a mix of canonical and non-canonical handles
    // =====================================================================================

    @Test
    void isCanonicalRestoreRejectsMixOfCanonicalAndNonCanonicalHandles() {
        KeyGroupRangeOffsets offsets = new KeyGroupRangeOffsets(FULL_RANGE);
        KeyedStateHandle canonical =
                new KeyGroupsSavepointStateHandle(
                        offsets, new ByteStreamStateHandle("dummy-canonical", new byte[] {1, 2, 3}));
        // The shape SlateDbCheckpointPointer#toKeyedStateHandle actually produces for its own
        // checkpoints: a plain KeyGroupsStateHandle, not the canonical-savepoint subtype.
        KeyedStateHandle nonCanonical =
                new KeyGroupsStateHandle(
                        offsets, new ByteStreamStateHandle("dummy-checkpoint", new byte[] {4, 5, 6}));

        assertThatThrownBy(
                        () ->
                                SlateDbCanonicalImporter.isCanonicalRestore(
                                        Arrays.asList(canonical, nonCanonical)))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining("canonical savepoint")
                .hasMessageContaining(KeyGroupsSavepointStateHandle.class.getName())
                .hasMessageContaining(KeyGroupsStateHandle.class.getName())
                .hasMessageContaining("Restart the job from a single source");
    }

    // =====================================================================================
    //  Seeding: RocksDB source backends
    // =====================================================================================

    private KeyedStateHandle createAllKindsSavepoint(File tempDir, int key1, int key2) throws Exception {
        try (RocksDbSource source = createRocksDbSource(tempDir, Collections.emptyList())) {
            AbstractKeyedStateBackend<Integer> backend = source.backend();

            var valueNsA =
                    backend.getPartitionedState(
                            "ns-a",
                            StringSerializer.INSTANCE,
                            new org.apache.flink.api.common.state.ValueStateDescriptor<>(
                                    "value-all", StringSerializer.INSTANCE));
            var listNsA =
                    backend.getPartitionedState(
                            "ns-a",
                            StringSerializer.INSTANCE,
                            new org.apache.flink.api.common.state.ListStateDescriptor<>(
                                    "list-all", StringSerializer.INSTANCE));
            var mapNsA =
                    backend.getPartitionedState(
                            "ns-a",
                            StringSerializer.INSTANCE,
                            new org.apache.flink.api.common.state.MapStateDescriptor<>(
                                    "map-all", StringSerializer.INSTANCE, StringSerializer.INSTANCE));
            var reducingNsA =
                    backend.getPartitionedState(
                            "ns-a",
                            StringSerializer.INSTANCE,
                            new org.apache.flink.api.common.state.ReducingStateDescriptor<>(
                                    "reducing-all", (a, b) -> a + b, IntSerializer.INSTANCE));
            var aggregatingNsA =
                    backend.getPartitionedState(
                            "ns-a",
                            StringSerializer.INSTANCE,
                            new org.apache.flink.api.common.state.AggregatingStateDescriptor<>(
                                    "aggregating-all", SUM, LongSerializer.INSTANCE));

            backend.setCurrentKey(key1);
            valueNsA.update("value-k1-ns-a");
            listNsA.addAll(Arrays.asList("k1-a-left", "k1-a-right"));
            mapNsA.put("k1-null", null);
            mapNsA.put("k1-a", "map-k1-a");
            reducingNsA.add(1);
            reducingNsA.add(2);
            aggregatingNsA.add(3);
            aggregatingNsA.add(4);

            backend.setCurrentKey(key2);
            valueNsA.update("value-k2-ns-a");
            listNsA.addAll(Arrays.asList("k2-a-left", "k2-a-right"));
            mapNsA.put("k2-null", null);
            mapNsA.put("k2-a", "map-k2-a");
            reducingNsA.add(10);
            reducingNsA.add(20);
            aggregatingNsA.add(30);
            aggregatingNsA.add(40);

            var valueNsB =
                    backend.getPartitionedState(
                            "ns-b",
                            StringSerializer.INSTANCE,
                            new org.apache.flink.api.common.state.ValueStateDescriptor<>(
                                    "value-all", StringSerializer.INSTANCE));
            var listNsB =
                    backend.getPartitionedState(
                            "ns-b",
                            StringSerializer.INSTANCE,
                            new org.apache.flink.api.common.state.ListStateDescriptor<>(
                                    "list-all", StringSerializer.INSTANCE));
            var mapNsB =
                    backend.getPartitionedState(
                            "ns-b",
                            StringSerializer.INSTANCE,
                            new org.apache.flink.api.common.state.MapStateDescriptor<>(
                                    "map-all", StringSerializer.INSTANCE, StringSerializer.INSTANCE));
            var reducingNsB =
                    backend.getPartitionedState(
                            "ns-b",
                            StringSerializer.INSTANCE,
                            new org.apache.flink.api.common.state.ReducingStateDescriptor<>(
                                    "reducing-all", (a, b) -> a + b, IntSerializer.INSTANCE));
            var aggregatingNsB =
                    backend.getPartitionedState(
                            "ns-b",
                            StringSerializer.INSTANCE,
                            new org.apache.flink.api.common.state.AggregatingStateDescriptor<>(
                                    "aggregating-all", SUM, LongSerializer.INSTANCE));

            backend.setCurrentKey(key1);
            valueNsB.update("value-k1-ns-b");
            listNsB.add("k1-b-only");
            mapNsB.put("k1-b", "map-k1-b");
            reducingNsB.add(5);
            aggregatingNsB.add(11);

            return runCanonicalSavepoint(backend);
        }
    }

    private KeyedStateHandle createTimerSavepoint(File tempDir, int keyA, int keyB) throws Exception {
        try (RocksDbSource source = createRocksDbSource(tempDir, Collections.emptyList())) {
            AbstractKeyedStateBackend<Integer> backend = source.backend();

            @SuppressWarnings("unchecked")
            KeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<Integer, VoidNamespace>> queue =
                    (KeyGroupedInternalPriorityQueue<TimerHeapInternalTimer<Integer, VoidNamespace>>)
                            backend.create(
                                    ET_QUEUE,
                                    new TimerSerializer<>(
                                            IntSerializer.INSTANCE, VoidNamespaceSerializer.INSTANCE));

            backend.setCurrentKey(keyA);
            queue.add(new TimerHeapInternalTimer<>(100L, keyA, VoidNamespace.INSTANCE));
            backend.setCurrentKey(keyB);
            queue.add(new TimerHeapInternalTimer<>(200L, keyB, VoidNamespace.INSTANCE));

            return runCanonicalSavepoint(backend);
        }
    }

    private RocksDbSource createRocksDbSource(File tempDir, Collection<KeyedStateHandle> handles)
            throws Exception {
        tempDir.mkdirs();
        MockEnvironment env =
                new MockEnvironmentBuilder()
                        .setTaskName("rocksdb-source")
                        .setManagedMemorySize(MemorySize.ofMebiBytes(128).getBytes())
                        .setTaskStateManager(new TestTaskStateManagerBuilder().build())
                        .setUserCodeClassLoader(getClass().getClassLoader())
                        .setTaskManagerRuntimeInfo(
                                new TestingTaskManagerRuntimeInfo(new Configuration(), tempDir))
                        .build();

        Configuration conf = new Configuration();
        // Already the default (RocksDBOptions#TIMER_SERVICE_FACTORY); set explicitly so the timer
        // test's canonical savepoint is unambiguously a PRIORITY_QUEUE keyed-section entry rather
        // than a raw-stream one (MIGRATION-PLAN.md fact 10), regardless of what Flink defaults to
        // in a later version.
        conf.set(
                RocksDBOptions.TIMER_SERVICE_FACTORY,
                EmbeddedRocksDBStateBackend.PriorityQueueStateType.ROCKSDB);
        EmbeddedRocksDBStateBackend rocksDbBackend =
                new EmbeddedRocksDBStateBackend().configure(conf, getClass().getClassLoader());

        AbstractKeyedStateBackend<Integer> backend =
                rocksDbBackend.createKeyedStateBackend(
                        new KeyedStateBackendParametersImpl<>(
                                env,
                                env.getJobID(),
                                "rocksdb-source",
                                IntSerializer.INSTANCE,
                                NUM_KEY_GROUPS,
                                FULL_RANGE,
                                env.getTaskKvStateRegistry(),
                                TtlTimeProvider.DEFAULT,
                                new UnregisteredMetricsGroup(),
                                handles,
                                new CloseableRegistry()));
        return new RocksDbSource(env, backend);
    }

    private static KeyedStateHandle runCanonicalSavepoint(AbstractKeyedStateBackend<Integer> backend)
            throws Exception {
        var snapshotRunner =
                StreamOperatorStateHandler.prepareCanonicalSavepoint(backend, new CloseableRegistry());
        RunnableFuture<SnapshotResult<KeyedStateHandle>> future =
                snapshotRunner.snapshot(
                        1L,
                        1L,
                        new MemCheckpointStreamFactory(1024 * 1024),
                        CheckpointOptions.alignedNoTimeout(
                                SavepointType.savepoint(SavepointFormatType.CANONICAL),
                                CheckpointStorageLocationReference.getDefault()));
        future.run();
        return future.get().getJobManagerOwnedSnapshot();
    }

    private record RocksDbSource(MockEnvironment env, AbstractKeyedStateBackend<Integer> backend)
            implements AutoCloseable {
        @Override
        public void close() throws Exception {
            try {
                backend.dispose();
            } finally {
                env.close();
            }
        }
    }

    // =====================================================================================
    //  Restore + verify: SlateDB target backend
    // =====================================================================================

    private SlateDbTarget createSlateDbTarget(File tempDir, Collection<KeyedStateHandle> handles)
            throws Exception {
        tempDir.mkdirs();
        MockEnvironment env = SlateDbStateTestBase.mockEnvironment(tempDir);

        Configuration conf = new Configuration();
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        // file:///, so the path is the absolute path minus its leading slash - TEST-PLAN.md §3 rule 5.
        conf.setString(SlateDbOptions.ROOT_PATH.key(), tempDir.getAbsolutePath().substring(1));
        SlateDbStateBackend backend =
                new SlateDbStateBackend().configure(conf, getClass().getClassLoader());

        @SuppressWarnings("unchecked")
        SlateDbKeyedStateBackend<Integer> keyedBackend =
                (SlateDbKeyedStateBackend<Integer>)
                        backend.createAsyncKeyedStateBackend(
                                new KeyedStateBackendParametersImpl<>(
                                        env,
                                        env.getJobID(),
                                        "slatedb-target",
                                        IntSerializer.INSTANCE,
                                        NUM_KEY_GROUPS,
                                        FULL_RANGE,
                                        env.getTaskKvStateRegistry(),
                                        TtlTimeProvider.DEFAULT,
                                        new UnregisteredMetricsGroup(),
                                        handles,
                                        new CloseableRegistry()));

        MailboxExecutor mailboxExecutor =
                new MailboxExecutorImpl(new TaskMailboxImpl(), 0, StreamTaskActionExecutor.IMMEDIATE);
        StateExecutionController<Integer> aec =
                new StateExecutionController<>(
                        mailboxExecutor,
                        (a, b) -> {},
                        keyedBackend.createStateExecutor(),
                        new DeclarationManager(),
                        EpochManager.ParallelMode.SERIAL_BETWEEN_EPOCH,
                        NUM_KEY_GROUPS,
                        100,
                        0,
                        1,
                        null,
                        null);
        keyedBackend.setup(aec);
        return new SlateDbTarget(env, keyedBackend, aec);
    }

    private static final class SlateDbTarget implements AutoCloseable {
        final MockEnvironment env;
        final SlateDbKeyedStateBackend<Integer> backend;
        private final StateExecutionController<Integer> aec;
        private RecordContext<Integer> context;

        SlateDbTarget(
                MockEnvironment env,
                SlateDbKeyedStateBackend<Integer> backend,
                StateExecutionController<Integer> aec) {
            this.env = env;
            this.backend = backend;
            this.aec = aec;
        }

        void setCurrentContext(Object record, int key) {
            context = aec.buildContext(record, key);
            context.retain();
            aec.setCurrentContext(context);
        }

        void drain() {
            context.release();
            aec.drainInflightRecords(0);
        }

        @Override
        public void close() throws Exception {
            try {
                backend.close();
            } finally {
                env.close();
            }
        }
    }

    private static void assertAllKindsPresent(
            SlateDbTarget target,
            int key,
            String namespace,
            String expectedValue,
            List<String> expectedList,
            String mapKey,
            String expectedMapValue,
            String nullMapKey,
            int expectedReducing,
            String expectedAggregating)
            throws Exception {
        ValueState<String> value =
                target.backend.getOrCreateKeyedState(
                        namespace,
                        StringSerializer.INSTANCE,
                        new ValueStateDescriptor<>("value-all", StringSerializer.INSTANCE));
        ListState<String> list =
                target.backend.getOrCreateKeyedState(
                        namespace,
                        StringSerializer.INSTANCE,
                        new ListStateDescriptor<>("list-all", StringSerializer.INSTANCE));
        MapState<String, String> map =
                target.backend.getOrCreateKeyedState(
                        namespace,
                        StringSerializer.INSTANCE,
                        new MapStateDescriptor<>(
                                "map-all", StringSerializer.INSTANCE, StringSerializer.INSTANCE));
        ReducingState<Integer> reducing =
                target.backend.getOrCreateKeyedState(
                        namespace,
                        StringSerializer.INSTANCE,
                        new ReducingStateDescriptor<>("reducing-all", (a, b) -> a + b, IntSerializer.INSTANCE));
        AggregatingState<Integer, String> aggregating =
                target.backend.getOrCreateKeyedState(
                        namespace,
                        StringSerializer.INSTANCE,
                        new AggregatingStateDescriptor<>("aggregating-all", SUM, LongSerializer.INSTANCE));
        target.setCurrentContext("verify", key);
        SlateDbStateTestBase.setNamespace(value, namespace);
        SlateDbStateTestBase.setNamespace(list, namespace);
        SlateDbStateTestBase.setNamespace(map, namespace);
        SlateDbStateTestBase.setNamespace(reducing, namespace);
        SlateDbStateTestBase.setNamespace(aggregating, namespace);

        assertThat(value.value()).isEqualTo(expectedValue);
        assertThat(list.get()).containsExactlyElementsOf(expectedList);
        if (nullMapKey != null) {
            assertThat(map.contains(nullMapKey)).isTrue();
            assertThat(map.get(nullMapKey)).isNull();
        }
        assertThat(map.contains(mapKey)).isTrue();
        assertThat(map.get(mapKey)).isEqualTo(expectedMapValue);
        assertThat(reducing.get()).isEqualTo(expectedReducing);
        assertThat(aggregating.get()).isEqualTo(expectedAggregating);
        target.drain();
    }

    // =====================================================================================
    //  Small helpers
    // =====================================================================================

    private static int findKeyForGroup(int keyGroup) {
        for (int candidate = 0; candidate < 100_000; candidate++) {
            if (KeyGroupRangeAssignment.assignToKeyGroup(candidate, NUM_KEY_GROUPS) == keyGroup) {
                return candidate;
            }
        }
        throw new IllegalStateException("Failed to find key for key-group " + keyGroup + '.');
    }

    private static final class SumAggregator implements AggregateFunction<Integer, Long, String> {
        @Override
        public Long createAccumulator() {
            return 0L;
        }

        @Override
        public Long add(Integer value, Long accumulator) {
            return accumulator + value;
        }

        @Override
        public String getResult(Long accumulator) {
            return "sum=" + accumulator;
        }

        @Override
        public Long merge(Long a, Long b) {
            return a + b;
        }
    }
}
