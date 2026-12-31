package io.slatedb.flink.state;

import org.apache.flink.api.common.state.v2.ListState;
import org.apache.flink.api.common.state.v2.ListStateDescriptor;
import org.apache.flink.api.common.state.v2.MapState;
import org.apache.flink.api.common.state.v2.MapStateDescriptor;
import org.apache.flink.api.common.state.v2.ReducingState;
import org.apache.flink.api.common.state.v2.ReducingStateDescriptor;
import org.apache.flink.api.common.state.v2.State;
import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.state.v2.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.core.asyncprocessing.InternalAsyncFuture;
import org.apache.flink.runtime.asyncprocessing.EpochManager;
import org.apache.flink.runtime.asyncprocessing.RecordContext;
import org.apache.flink.runtime.asyncprocessing.StateRequest;
import org.apache.flink.runtime.asyncprocessing.StateRequestType;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.util.function.BiFunctionWithException;
import org.apache.flink.util.function.FunctionWithException;
import org.apache.flink.util.function.ThrowingConsumer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * COVERAGE-GAP-PLAN.md Phase 3: hand-built {@link StateRequest}s fed straight to a real {@link
 * SlateDbStateExecutor}, bypassing the phase 1 harness's {@code aec}/mailbox entirely, so each case
 * controls exactly what shares a batch - the same approach {@code SlateDbBatchOrderingTest} and
 * ForSt's {@code ForStDBOperationTestBase} use. Reuses {@link SlateDbStateTestBase} only for
 * backend/state construction (its {@code aec} is still wired, since {@code
 * SlateDbKeyedStateBackend#getOrCreateKeyedState} requires {@code setup()} to have run first, and a
 * few cases read back through it for convenience) but never calls {@code setCurrentContext}/{@code
 * drain} - {@link #executor} is driven directly instead.
 */
class SlateDbExecutorOperationTest extends SlateDbStateTestBase {

    private SlateDbStateExecutor executor;

    @BeforeEach
    void wireExecutor() {
        executor = (SlateDbStateExecutor) keyedBackend.createStateExecutor();
    }

    private static RecordContext<String> recordContext(String key) {
        return new RecordContext<>(key, key, ctx -> {}, 0, new EpochManager.Epoch(0), 0);
    }

    private static <OUT> TestAsyncFuture<OUT> future() {
        return new TestAsyncFuture<>();
    }

    private static <IN, OUT> StateRequest<String, ?, IN, OUT> request(
            State state,
            StateRequestType type,
            IN payload,
            RecordContext<String> ctx,
            TestAsyncFuture<OUT> future) {
        return new StateRequest<>(state, type, false, payload, future, ctx);
    }

    private static SlateDbRequestContainer containerOf(StateRequest<?, ?, ?, ?>... requests) {
        SlateDbRequestContainer container = new SlateDbRequestContainer();
        for (StateRequest<?, ?, ?, ?> r : requests) {
            container.offer(r);
        }
        return container;
    }

    private ValueState<Long> longValueState(String name) throws Exception {
        return keyedBackend.getOrCreateKeyedState(
                VoidNamespace.INSTANCE,
                VoidNamespaceSerializer.INSTANCE,
                new ValueStateDescriptor<>(name, LongSerializer.INSTANCE));
    }

    private MapState<String, Long> longMapState(String name) throws Exception {
        return keyedBackend.getOrCreateKeyedState(
                VoidNamespace.INSTANCE,
                VoidNamespaceSerializer.INSTANCE,
                new MapStateDescriptor<>(name, StringSerializer.INSTANCE, LongSerializer.INSTANCE));
    }

    // ==================================================================================
    // 1. Write batch per kind, from ForStWriteBatchOperationTest
    // ==================================================================================

    @Test
    void writeBatchAcrossKindsInOneContainerCommitsAll() throws Exception {
        ValueState<Long> value = longValueState("v");
        MapState<String, Long> map = longMapState("m");

        RecordContext<String> ctx = recordContext("k1");
        StateRequest<String, ?, Long, Void> valueUpdate =
                request(value, StateRequestType.VALUE_UPDATE, 42L, ctx, future());
        StateRequest<String, ?, Tuple2<String, Long>, Void> mapPutA =
                request(map, StateRequestType.MAP_PUT, Tuple2.of("a", 1L), ctx, future());
        StateRequest<String, ?, Tuple2<String, Long>, Void> mapPutB =
                request(map, StateRequestType.MAP_PUT, Tuple2.of("b", 2L), ctx, future());
        StateRequest<String, ?, String, Void> mapRemoveB =
                request(map, StateRequestType.MAP_REMOVE, "b", ctx, future());

        executor.executeBatchRequests(containerOf(valueUpdate, mapPutA, mapPutB, mapRemoveB))
                .get(10, TimeUnit.SECONDS);

        setCurrentContext("record", "k1");
        assertThat(value.value()).isEqualTo(42L);
        assertThat(map.get("a")).isEqualTo(1L);
        assertThat(map.get("b")).isNull();
        drain();
    }

    // testWriteBatchWithNullValue: map put of null value, value update of null.
    @Test
    void writeBatchWithNullValueShapes() throws Exception {
        ValueState<Long> value = longValueState("v");
        MapState<String, Long> map = longMapState("m");

        RecordContext<String> ctx = recordContext("k1");
        StateRequest<String, ?, Long, Void> valueUpdateNull =
                request(value, StateRequestType.VALUE_UPDATE, null, ctx, future());
        StateRequest<String, ?, Tuple2<String, Long>, Void> mapPutNull =
                request(map, StateRequestType.MAP_PUT, Tuple2.of("present-null", null), ctx, future());

        executor.executeBatchRequests(containerOf(valueUpdateNull, mapPutNull)).get(10, TimeUnit.SECONDS);

        setCurrentContext("record", "k1");
        assertThat(value.value()).isNull();
        assertThat(map.get("present-null")).isNull();
        assertThat(map.contains("present-null")).isTrue();
        drain();
    }

    // ==================================================================================
    // 2. Batched gets across keys, from ForStGeneralMultiGetOperationTest
    // ==================================================================================

    @Test
    void fiftyValueGetsMixingHitsAndMissesEachResolveIndependently() throws Exception {
        ValueState<Long> state = longValueState("v");

        // Seed the even keys only, through the normal harness.
        for (int i = 0; i < 50; i += 2) {
            setCurrentContext("record", "key-" + i);
            state.asyncUpdate((long) i);
            drain();
        }

        StateRequest<?, ?, ?, ?>[] gets = new StateRequest[50];
        TestAsyncFuture<Long>[] futures = new TestAsyncFuture[50];
        for (int i = 0; i < 50; i++) {
            futures[i] = future();
            gets[i] = request(state, StateRequestType.VALUE_GET, null, recordContext("key-" + i), futures[i]);
        }

        executor.executeBatchRequests(containerOf(gets)).get(10, TimeUnit.SECONDS);

        for (int i = 0; i < 50; i++) {
            Long result = futures[i].get(2, TimeUnit.SECONDS);
            if (i % 2 == 0) {
                assertThat(result).as("key-%d (hit)", i).isEqualTo((long) i);
            } else {
                assertThat(result).as("key-%d (miss)", i).isNull();
            }
        }
    }

    @Test
    void mapGetsAndIsEmptyOnAnEmptyMap() throws Exception {
        MapState<String, Long> state = longMapState("m");
        RecordContext<String> ctx = recordContext("never-touched");

        TestAsyncFuture<Long> getFuture = future();
        TestAsyncFuture<Boolean> isEmptyFuture = future();
        StateRequest<String, ?, String, Long> get =
                request(state, StateRequestType.MAP_GET, "any-key", ctx, getFuture);
        StateRequest<String, ?, Void, Boolean> isEmpty =
                request(state, StateRequestType.MAP_IS_EMPTY, null, ctx, isEmptyFuture);

        executor.executeBatchRequests(containerOf(get, isEmpty)).get(10, TimeUnit.SECONDS);

        assertThat(getFuture.get(2, TimeUnit.SECONDS)).isNull();
        assertThat(isEmptyFuture.get(2, TimeUnit.SECONDS)).isTrue();
    }

    // ==================================================================================
    // 3. Iteration, from ForStDBIterateOperationTest: page seam at 128.
    // ==================================================================================

    @Test
    void mapIterationAcrossPageSeamDeliversEveryEntryExactlyOnce() throws Exception {
        MapState<String, Long> state = longMapState("m");
        int count = 300;

        setCurrentContext("record", "k1");
        for (int i = 0; i < count; i++) {
            state.asyncPut("uk-" + i, (long) i);
        }
        drain();

        TestAsyncFuture<SlateDbMapIterator<Map.Entry<String, Long>>> iterFuture = future();
        StateRequest<String, ?, Void, SlateDbMapIterator<Map.Entry<String, Long>>> iter =
                request(state, StateRequestType.MAP_ITER, null, recordContext("k1"), iterFuture);

        executor.executeBatchRequests(containerOf(iter)).get(10, TimeUnit.SECONDS);

        SlateDbMapIterator<Map.Entry<String, Long>> first = iterFuture.get(2, TimeUnit.SECONDS);
        Set<Long> seen = new HashSet<>();
        // onNextSync drains the first page's cache, then - since count exceeds the 128-entry page
        // limit - follows hasNextLoading() through however many ITERATOR_LOADING round trips it
        // takes, all synchronously and all through the real executor via the state's own
        // stateRequestHandler (this harness's already-wired aec).
        first.onNextSync(entry -> assertThat(seen.add(entry.getValue())).as("uk-%d duplicated", entry.getValue()).isTrue());

        assertThat(seen).hasSize(count);
    }

    // ==================================================================================
    // 4. Map clear and same-container put, both arrival orders.
    // ==================================================================================

    @Test
    void mapPutAfterClearInOneContainerSurvivesTheClear() throws Exception {
        MapState<String, Long> state = longMapState("m");

        setCurrentContext("record", "k1");
        state.asyncPut("old", 1L);
        drain();

        RecordContext<String> ctx = recordContext("k1");
        StateRequest<String, ?, Void, Void> clear = request(state, StateRequestType.CLEAR, null, ctx, future());
        StateRequest<String, ?, Tuple2<String, Long>, Void> put =
                request(state, StateRequestType.MAP_PUT, Tuple2.of("new", 2L), ctx, future());

        // Arrival order: clear, then put. The prefix conflict must force the put into its own,
        // later wave, so it lands after the clear's delete-everything-under-the-prefix scan.
        executor.executeBatchRequests(containerOf(clear, put)).get(10, TimeUnit.SECONDS);

        setCurrentContext("record", "k1");
        assertThat(state.get("old")).isNull();
        assertThat(state.get("new")).isEqualTo(2L);
        drain();
    }

    @Test
    void mapPutBeforeClearInOneContainerDoesNotSurviveTheClear() throws Exception {
        MapState<String, Long> state = longMapState("m");

        setCurrentContext("record", "k1");
        state.asyncPut("old", 1L);
        drain();

        RecordContext<String> ctx = recordContext("k1");
        StateRequest<String, ?, Tuple2<String, Long>, Void> put =
                request(state, StateRequestType.MAP_PUT, Tuple2.of("new", 2L), ctx, future());
        StateRequest<String, ?, Void, Void> clear = request(state, StateRequestType.CLEAR, null, ctx, future());

        // Reverse arrival order: put, then clear. The put's wave must commit before the clear's
        // scan runs, so the clear sees (and deletes) "new" too, alongside the pre-existing "old".
        executor.executeBatchRequests(containerOf(put, clear)).get(10, TimeUnit.SECONDS);

        setCurrentContext("record", "k1");
        assertThat(state.get("old")).isNull();
        assertThat(state.get("new")).isNull();
        assertThat(state.isEmpty()).isTrue();
        drain();
    }

    // ==================================================================================
    // 5. Deserialization-failure propagation.
    // ==================================================================================

    @Test
    void getWithIncompatibleSerializerFailsTheFutureRatherThanHanging() throws Exception {
        ValueState<String> written =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ValueStateDescriptor<>("v", StringSerializer.INSTANCE));
        int stateId = ((SlateDbInnerTable<?>) written).getStateId();

        // A short string - StringSerializer's length-prefix-plus-chars encoding is a handful of
        // bytes, well under the 8 LongSerializer.deserialize unconditionally reads.
        setCurrentContext("record", "k1");
        written.asyncUpdate("x");
        drain();

        // A second state over the exact same stateId (so it reads the exact same SlateDB keys),
        // built directly rather than through getOrCreateKeyedState (which dedupes by stateId and
        // would just hand back `written`), with a value serializer that cannot parse the short
        // string blob actually stored: LongSerializer.deserialize always reads a fixed 8 bytes,
        // more than the stored value has.
        SlateDbValueState<String, VoidNamespace, Long> incompatible =
                new SlateDbValueState<>(
                        null,
                        new SlateDbStateSerde<>(
                                stateId,
                                new SlateDbKeyEncoder(1),
                                StringSerializer.INSTANCE,
                                VoidNamespace.INSTANCE,
                                VoidNamespaceSerializer.INSTANCE),
                        LongSerializer.INSTANCE);

        TestAsyncFuture<Long> getFuture = future();
        StateRequest<String, ?, Void, Long> get =
                request(incompatible, StateRequestType.VALUE_GET, null, recordContext("k1"), getFuture);

        // The batch's own future is allowed to fail too - what matters is that it does not hang.
        assertThatThrownBy(() -> executor.executeBatchRequests(containerOf(get)).get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class);
        assertThatThrownBy(() -> getFuture.get(1, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
    }

    // ==================================================================================
    // 6. Shutdown with a container in flight.
    // ==================================================================================

    @Test
    void shutdownWithAContainerInFlightCompletesWithoutHanging() throws Exception {
        ValueState<Long> state = longValueState("v");

        StateRequest<?, ?, ?, ?>[] updates = new StateRequest[200];
        for (int i = 0; i < 200; i++) {
            updates[i] =
                    request(
                            state,
                            StateRequestType.VALUE_UPDATE,
                            (long) i,
                            recordContext("key-" + i),
                            future());
        }

        CompletableFuture<Void> batch = executor.executeBatchRequests(containerOf(updates));

        long start = System.nanoTime();
        executor.shutdown();
        long shutdownMillis = (System.nanoTime() - start) / 1_000_000;

        assertThat(shutdownMillis).as("shutdown() must not block for its full 10s drain window").isLessThan(9_000);
        // Normally or exceptionally, but bounded - a real batch this size finishes well inside
        // the wait; what matters is that shutdown() itself never hangs waiting for it.
        try {
            batch.get(1, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            throw new AssertionError("batch did not complete within a bound after shutdown()", e);
        } catch (ExecutionException e) {
            // Completed exceptionally is fine too - only a hang (TimeoutException) is not.
        }
    }

    // ==================================================================================
    // 7. The sync path: executeRequestSync per request type that supports it.
    // ==================================================================================

    @Test
    void executeRequestSyncCompletesWellUnderTheFiveMinuteGuard() throws Exception {
        ValueState<Long> value = longValueState("v");
        MapState<String, Long> map = longMapState("m");
        ReducingState<Long> reducing =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ReducingStateDescriptor<>("r", Long::sum, LongSerializer.INSTANCE));

        long start = System.nanoTime();

        executor.executeRequestSync(
                request(value, StateRequestType.VALUE_UPDATE, 7L, recordContext("k1"), future()));
        executor.executeRequestSync(
                request(value, StateRequestType.VALUE_GET, null, recordContext("k1"), future()));
        executor.executeRequestSync(
                request(
                        map,
                        StateRequestType.MAP_PUT,
                        Tuple2.of("a", 1L),
                        recordContext("k1"),
                        future()));
        executor.executeRequestSync(
                request(map, StateRequestType.MAP_GET, "a", recordContext("k1"), future()));
        executor.executeRequestSync(
                request(reducing, StateRequestType.REDUCING_ADD, 3L, recordContext("k1"), future()));
        executor.executeRequestSync(
                request(reducing, StateRequestType.REDUCING_GET, null, recordContext("k1"), future()));

        long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
        assertThat(elapsedMillis).as("six sync requests, nowhere near the 5-minute guard").isLessThan(5_000);

        setCurrentContext("record", "k1");
        assertThat(value.value()).isEqualTo(7L);
        assertThat(map.get("a")).isEqualTo(1L);
        assertThat(reducing.get()).isEqualTo(3L);
        drain();
    }

    // ==================================================================================
    // 8. Flink's, not ours: two unchained asyncAdd calls for one key each fold against Flink's own
    // stale REDUCING_GET before either reaches this backend, so REDUCING_ADD/AGGREGATING_ADD arrive
    // as plain puts with no function reference this executor could use to redo the fold. Confirmed
    // against Flink 2.3.0's AbstractReducingState/AbstractAggregatingState source and characterized,
    // not fixed, under COVERAGE-FOLLOWUP-PLAN.md Phase 1: not fixable at this layer.
    // ==================================================================================

    @Test
    void twoReducingAddsToSameKeyInOneContainerLoseTheFirst() throws Exception {
        ReducingState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ReducingStateDescriptor<>("r", Long::sum, LongSerializer.INSTANCE));

        RecordContext<String> ctx = recordContext("k1");
        // As if two unchained asyncAdd(3) / asyncAdd(4) calls in the same record's processing had
        // each folded against the same stale (absent) read, and only their REDUCING_ADD writes
        // land together. Both carry an already-folded final value, not a delta, and this executor
        // holds no reference to the reduce function that produced it, so there is nothing here to
        // redo: last-write-wins is correct for a plain put, and that is genuinely what each of
        // these is by the time it reaches the executor.
        StateRequest<String, ?, Long, Void> add1 =
                request(state, StateRequestType.REDUCING_ADD, 3L, ctx, future());
        StateRequest<String, ?, Long, Void> add2 =
                request(state, StateRequestType.REDUCING_ADD, 4L, ctx, future());

        executor.executeBatchRequests(containerOf(add1, add2)).get(10, TimeUnit.SECONDS);

        setCurrentContext("record", "k1");
        assertThat(state.get())
                .as("last write wins, correct at this layer; Flink already folded upstream and this executor cannot redo it")
                .isEqualTo(4L);
        drain();
    }

    @Test
    void reducingGetsToSameKeyInOneContainerDoSplitAcrossWaves() throws Exception {
        // Contrast with the above: REDUCING_GET is not a plain write, so a GET touching the same key
        // as a write does force a new wave. splitIntoWaves works correctly here; the method above
        // fails for a different reason entirely, one this container has no visibility into.
        ReducingState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ReducingStateDescriptor<>("r", Long::sum, LongSerializer.INSTANCE));

        RecordContext<String> ctx = recordContext("k1");
        TestAsyncFuture<Long> get1Future = future();
        TestAsyncFuture<Long> get2Future = future();
        StateRequest<String, ?, Void, Long> get1 =
                request(state, StateRequestType.REDUCING_GET, null, ctx, get1Future);
        StateRequest<String, ?, Long, Void> add =
                request(state, StateRequestType.REDUCING_ADD, 5L, ctx, future());
        StateRequest<String, ?, Void, Long> get2 =
                request(state, StateRequestType.REDUCING_GET, null, ctx, get2Future);

        executor.executeBatchRequests(containerOf(get1, add, get2)).get(10, TimeUnit.SECONDS);

        assertThat(get1Future.get(2, TimeUnit.SECONDS)).as("get1 ran before the add committed").isNull();
        assertThat(get2Future.get(2, TimeUnit.SECONDS))
                .as("get2 arrived after the add in this container and its own wave, so it must see it")
                .isEqualTo(5L);
    }

    @Test
    void laterBatchWriteToTheSameKeyWinsWhileTheEarlierBatchStillReads() throws Exception {
        ValueState<Long> value = longValueState("v");

        for (int round = 0; round < 20; round++) {
            String key = "k" + round;
            RecordContext<String> ctx = recordContext(key);
            StateRequest<String, ?, Void, Long> unrelatedRead =
                    request(value, StateRequestType.VALUE_GET, null, recordContext("other"), future());
            StateRequest<String, ?, Long, Void> earlierWrite =
                    request(value, StateRequestType.VALUE_UPDATE, 1L, ctx, future());
            StateRequest<String, ?, Long, Void> laterWrite =
                    request(value, StateRequestType.VALUE_UPDATE, 2L, ctx, future());

            CompletableFuture<Void> earlierBatch =
                    executor.executeBatchRequests(containerOf(unrelatedRead, earlierWrite));
            CompletableFuture<Void> laterBatch =
                    executor.executeBatchRequests(containerOf(laterWrite));
            earlierBatch.get(10, TimeUnit.SECONDS);
            laterBatch.get(10, TimeUnit.SECONDS);

            setCurrentContext("record", key);
            assertThat(value.value()).as("round %d", round).isEqualTo(2L);
            drain();
        }
    }

    @Test
    void laterBatchListAddKeepsTheEarlierBatchListAddToTheSameKey() throws Exception {
        ListState<Long> list =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ListStateDescriptor<>("l", LongSerializer.INSTANCE));
        ValueState<Long> value = longValueState("v");

        for (int round = 0; round < 20; round++) {
            String key = "k" + round;
            RecordContext<String> ctx = recordContext(key);
            StateRequest<String, ?, Void, Long> unrelatedRead =
                    request(value, StateRequestType.VALUE_GET, null, recordContext("other"), future());
            StateRequest<String, ?, Long, Void> earlierAdd =
                    request(list, StateRequestType.LIST_ADD, 1L, ctx, future());
            StateRequest<String, ?, Long, Void> laterAdd =
                    request(list, StateRequestType.LIST_ADD, 2L, ctx, future());

            CompletableFuture<Void> earlierBatch =
                    executor.executeBatchRequests(containerOf(unrelatedRead, earlierAdd));
            CompletableFuture<Void> laterBatch = executor.executeBatchRequests(containerOf(laterAdd));
            earlierBatch.get(10, TimeUnit.SECONDS);
            laterBatch.get(10, TimeUnit.SECONDS);

            setCurrentContext("record", key);
            assertThat(list.get()).as("round %d", round).containsExactly(1L, 2L);
            drain();
        }
    }

    @Test
    void requestsAndSnapshotsCompleteWhileEveryCommonPoolWorkerIsBlocked() throws Exception {
        ValueState<Long> value = longValueState("v");
        int workers = ForkJoinPool.commonPool().getParallelism();
        CountDownLatch blocked = new CountDownLatch(workers);
        CountDownLatch release = new CountDownLatch(1);
        for (int i = 0; i < workers; i++) {
            ForkJoinPool.commonPool()
                    .execute(
                            () -> {
                                blocked.countDown();
                                try {
                                    release.await();
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                            });
        }
        assertThat(blocked.await(10, TimeUnit.SECONDS)).isTrue();

        try {
            RecordContext<String> ctx = recordContext("k1");
            TestAsyncFuture<Long> read = future();
            executor.executeBatchRequests(
                            containerOf(request(value, StateRequestType.VALUE_UPDATE, 7L, ctx, future())))
                    .get(10, TimeUnit.SECONDS);
            executor.executeBatchRequests(
                            containerOf(request(value, StateRequestType.VALUE_GET, null, ctx, read)))
                    .get(10, TimeUnit.SECONDS);
            assertThat(read.get(2, TimeUnit.SECONDS)).isEqualTo(7L);

            Thread snapshotThread =
                    new Thread(
                            () -> {
                                try {
                                    keyedBackend
                                            .snapshot(
                                                    1L,
                                                    1L,
                                                    null,
                                                    CheckpointOptions.forCheckpointWithDefaultLocation())
                                            .get();
                                } catch (Exception e) {
                                    throw new IllegalStateException(e);
                                }
                            });
            snapshotThread.start();
            snapshotThread.join(10_000);
            assertThat(snapshotThread.isAlive()).as("snapshot still waiting on the common pool").isFalse();
        } finally {
            release.countDown();
        }
    }

    /**
     * A {@code CompletableFuture}-backed {@link InternalAsyncFuture} for requests that never go
     * through {@code AsyncExecutionController} - same role as ForSt's {@code
     * ForStDBOperationTestBase.TestAsyncFuture}. Unlike that one, {@link #completeExceptionally}
     * actually completes the future (ForSt's leaves it as a no-op): these tests need to observe a
     * request failing, not just that it does not hang.
     */
    private static final class TestAsyncFuture<T> implements InternalAsyncFuture<T> {
        private final CompletableFuture<T> future = new CompletableFuture<>();

        T get(long timeout, TimeUnit unit) throws Exception {
            return future.get(timeout, unit);
        }

        @Override
        public boolean isDone() {
            return future.isDone();
        }

        @Override
        public T get() {
            try {
                return future.get();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public void complete(T result) {
            future.complete(result);
        }

        @Override
        public void completeExceptionally(String message, Throwable ex) {
            future.completeExceptionally(ex);
        }

        @Override
        public void thenSyncAccept(ThrowingConsumer<? super T, ? extends Exception> action) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <U> InternalAsyncFuture<U> thenApply(
                FunctionWithException<? super T, ? extends U, ? extends Exception> fn) {
            throw new UnsupportedOperationException();
        }

        @Override
        public InternalAsyncFuture<Void> thenAccept(
                ThrowingConsumer<? super T, ? extends Exception> action) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <U> InternalAsyncFuture<U> thenCompose(
                FunctionWithException<? super T, ? extends org.apache.flink.api.common.state.v2.StateFuture<U>, ? extends Exception>
                        action) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <U, V> InternalAsyncFuture<V> thenCombine(
                org.apache.flink.api.common.state.v2.StateFuture<? extends U> other,
                BiFunctionWithException<? super T, ? super U, ? extends V, ? extends Exception> fn) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <U, V> InternalAsyncFuture<Tuple2<Boolean, Object>> thenConditionallyApply(
                FunctionWithException<? super T, Boolean, ? extends Exception> condition,
                FunctionWithException<? super T, ? extends U, ? extends Exception> actionIfTrue,
                FunctionWithException<? super T, ? extends V, ? extends Exception> actionIfFalse) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <U> InternalAsyncFuture<Tuple2<Boolean, U>> thenConditionallyApply(
                FunctionWithException<? super T, Boolean, ? extends Exception> condition,
                FunctionWithException<? super T, ? extends U, ? extends Exception> actionIfTrue) {
            throw new UnsupportedOperationException();
        }

        @Override
        public InternalAsyncFuture<Boolean> thenConditionallyAccept(
                FunctionWithException<? super T, Boolean, ? extends Exception> condition,
                ThrowingConsumer<? super T, ? extends Exception> actionIfTrue,
                ThrowingConsumer<? super T, ? extends Exception> actionIfFalse) {
            throw new UnsupportedOperationException();
        }

        @Override
        public InternalAsyncFuture<Boolean> thenConditionallyAccept(
                FunctionWithException<? super T, Boolean, ? extends Exception> condition,
                ThrowingConsumer<? super T, ? extends Exception> actionIfTrue) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <U, V> InternalAsyncFuture<Tuple2<Boolean, Object>> thenConditionallyCompose(
                FunctionWithException<? super T, Boolean, ? extends Exception> condition,
                FunctionWithException<? super T, ? extends org.apache.flink.api.common.state.v2.StateFuture<U>, ? extends Exception>
                        actionIfTrue,
                FunctionWithException<? super T, ? extends org.apache.flink.api.common.state.v2.StateFuture<V>, ? extends Exception>
                        actionIfFalse) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <U> InternalAsyncFuture<Tuple2<Boolean, U>> thenConditionallyCompose(
                FunctionWithException<? super T, Boolean, ? extends Exception> condition,
                FunctionWithException<? super T, ? extends org.apache.flink.api.common.state.v2.StateFuture<U>, ? extends Exception>
                        actionIfTrue) {
            throw new UnsupportedOperationException();
        }
    }
}
