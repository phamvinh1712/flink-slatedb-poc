package io.slatedb.flink.state;

import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.state.v2.ReducingState;
import org.apache.flink.api.common.state.v2.ReducingStateDescriptor;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import io.slatedb.flink.state.PointSerializer.Point;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * COVERAGE-GAP-PLAN.md Phase 2, ReducingState rows of the 26-case catalog (rows 1, 2, 17-20, 24-26).
 * Rows 21-23 (key/namespace isolation, null-namespace) live in {@link SlateDbStateIsolationTest}.
 */
class SlateDbReducingStateSemanticsTest extends SlateDbStateTestBase {

    /**
     * Row 26's rows are tiny accumulators, not padded blobs like the value/map tests use, so the
     * threshold is smaller too: enough distinct rows still needs to add up to several multiples of
     * this to force repeated L0 flushes.
     */
    @Override
    protected void configureBackend(Configuration conf) {
        conf.setString(SlateDbOptions.SETTINGS_PREFIX + "l0_sst_size_bytes", "16384");
    }

    private ReducingState<Long> sumReducingState(String name) throws Exception {
        return keyedBackend.getOrCreateKeyedState(
                VoidNamespace.INSTANCE,
                VoidNamespaceSerializer.INSTANCE,
                new ReducingStateDescriptor<>(name, Long::sum, LongSerializer.INSTANCE));
    }

    // Row 1: reducingStateGetReturnsNullWhenAbsent
    @Test
    void getOnAbsentStateReturnsNull() throws Exception {
        ReducingState<Long> state = sumReducingState("r");

        setCurrentContext("record", "k1");
        assertThat(state.get()).isNull();
        drain();
    }

    // Row 2: reducingStateClearRemovesRow
    @Test
    void clearRemovesRow() throws Exception {
        ReducingState<Long> state = sumReducingState("r");

        setCurrentContext("record", "k1");
        state.asyncAdd(5L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).isEqualTo(5L);
        state.asyncClear();
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).isNull();
        drain();
    }

    // Row 17: reducingStateAddOnEmptyWritesValue
    @Test
    void addOnEmptyWritesValueDirectly() throws Exception {
        ReducingState<Long> state = sumReducingState("r");

        // AbstractReducingState.add(): oldValue == null skips reduceFunction entirely and stores
        // the new value as-is - there is nothing to fold yet.
        setCurrentContext("record", "k1");
        state.asyncAdd(7L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).isEqualTo(7L);
        drain();
    }

    // Row 18: reducingStateAddAccumulatesViaReduceFunction
    @Test
    void addAccumulatesViaReduceFunctionOverManyAdds() throws Exception {
        ReducingState<Long> state = sumReducingState("r");

        // One drain per add, not one drain for all 100: asyncAdd is read-then-write
        // (asyncGetInternal().thenCompose(... asyncUpdateInternal)), and SlateDbStateExecutor reads
        // a wave's requests before any of that same wave's writes commit. Two asyncAdd calls to the
        // same key queued into the same wave both read the pre-wave value, and both write - the
        // second write clobbers the first, silently losing it. Confirmed empirically: this test
        // originally batched all 100 adds before one drain and got 2035, not the expected 5050.
        long expected = 0;
        for (long i = 1; i <= 100; i++) {
            setCurrentContext("record", "k1");
            state.asyncAdd(i);
            drain();
            expected += i;
        }

        setCurrentContext("record", "k1");
        assertThat(state.get()).isEqualTo(expected);
        drain();
    }

    // Row 19: aggregateAddExceptionPreservesPersistedValue, reduce-function half
    @Test
    void reduceFunctionExceptionPreservesPersistedValue() throws Exception {
        AtomicInteger reduceCalls = new AtomicInteger();
        ReduceFunction<Long> throwsOnThirdReduce =
                (a, b) -> {
                    if (reduceCalls.incrementAndGet() == 3) {
                        throw new RuntimeException("boom");
                    }
                    return a + b;
                };
        ReducingState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ReducingStateDescriptor<>("r", throwsOnThirdReduce, LongSerializer.INSTANCE));

        // add(1): no reduce call (oldValue null). add(2): reduce call #1 -> 3. add(3): reduce call
        // #2 -> 6. add(4): reduce call #3 throws; AbstractReducingState.add() never reaches
        // updateInternal in that branch, so the persisted value stays at 6.
        setCurrentContext("record", "k1");
        state.add(1L);
        state.add(2L);
        state.add(3L);
        assertThat(state.get()).isEqualTo(6L);

        assertThatThrownBy(() -> state.add(4L)).isInstanceOf(RuntimeException.class);

        assertThat(state.get()).isEqualTo(6L);
        drain();
    }

    // Row 20: reducingStateRoundTripsCustomPojoSerializer
    @Test
    void customPojoSerializerRoundTripsThroughSnapshotAndRestore() throws Exception {
        ReducingStateDescriptor<Point> descriptor =
                new ReducingStateDescriptor<>("p", Point::plus, PointSerializer.INSTANCE);
        ReducingState<Point> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        // Two drains, not one: see addAccumulatesViaReduceFunctionOverManyAdds's comment - two
        // asyncAdd calls to the same key in the same wave both read the pre-wave value and the
        // second write clobbers the first.
        setCurrentContext("record", "k1");
        state.asyncAdd(new Point(1, 2));
        drain();
        setCurrentContext("record", "k1");
        state.asyncAdd(new Point(3, 4));
        drain();

        snapshotAndRestore(1L);

        ReducingState<Point> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "k1");
        assertThat(restored.get()).isEqualTo(new Point(4, 6));
        drain();
    }

    // Row 24: reRegisteringSameStateIsIdempotent
    @Test
    void reRegisteringSameStateIsIdempotent() throws Exception {
        ReducingStateDescriptor<Long> descriptor =
                new ReducingStateDescriptor<>("r", Long::sum, LongSerializer.INSTANCE);
        ReducingState<Long> first =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        ReducingState<Long> second =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        assertThat(second).isSameAs(first);

        setCurrentContext("record", "k1");
        first.asyncAdd(4L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(second.get()).isEqualTo(4L);
        drain();
    }

    // Row 25: reducingStateSchemaRoundTripsThroughWriteAndRead
    @Test
    void schemaRoundTripsThroughSnapshotAndRestore() throws Exception {
        ReducingStateDescriptor<Long> descriptor =
                new ReducingStateDescriptor<>("r", Long::sum, LongSerializer.INSTANCE);
        ReducingState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncAdd(3L);
        drain();
        setCurrentContext("record", "k1");
        state.asyncAdd(4L);
        drain();

        snapshotAndRestore(1L);

        ReducingState<Long> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "k1");
        assertThat(restored.get()).isEqualTo(7L);
        drain();
    }

    // Row 26: reducingReadWriteExceedsFourMemtables
    @Test
    void writesCrossingMemtableFlushesSurviveReads() throws Exception {
        int rowCount = 3000;

        // Long-namespaced, not sumReducingState()'s VoidNamespace registration: setNamespace below
        // needs a namespace serializer that actually accepts a Long.
        ReducingState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        0L, LongSerializer.INSTANCE, new ReducingStateDescriptor<>("r", Long::sum, LongSerializer.INSTANCE));

        // One drain per namespace: switching setCurrentNamespace before a previous asyncAdd's
        // read-then-write chain has actually run (which happens at drain(), not at the asyncAdd
        // call) resolves every queued request against whatever namespace is current by then, not
        // the one that was current when each call was made.
        for (int i = 0; i < rowCount; i++) {
            setCurrentContext("record", "seed");
            setNamespace(state, (long) i);
            state.asyncAdd((long) (1000 + i));
            drain();
        }

        for (int i = 0; i < rowCount; i++) {
            setCurrentContext("record", "seed");
            setNamespace(state, (long) i);
            assertThat(state.get()).isEqualTo(1000L + i);
            drain();
        }
    }
}
