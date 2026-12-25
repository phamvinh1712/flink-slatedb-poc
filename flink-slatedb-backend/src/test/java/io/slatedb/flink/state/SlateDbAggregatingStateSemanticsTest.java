package io.slatedb.flink.state;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.state.v2.AggregatingState;
import org.apache.flink.api.common.state.v2.AggregatingStateDescriptor;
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
 * COVERAGE-GAP-PLAN.md Phase 2, AggregatingState rows of the 26-case catalog (rows 1, 2, 17-20,
 * 24-26). Rows 21-23 (key/namespace isolation, null-namespace) live in
 * {@link SlateDbStateIsolationTest}.
 */
class SlateDbAggregatingStateSemanticsTest extends SlateDbStateTestBase {

    private static final AggregateFunction<Long, Long, Long> SUM =
            new AggregateFunction<Long, Long, Long>() {
                @Override
                public Long createAccumulator() {
                    return 0L;
                }

                @Override
                public Long add(Long value, Long accumulator) {
                    return accumulator + value;
                }

                @Override
                public Long getResult(Long accumulator) {
                    return accumulator;
                }

                @Override
                public Long merge(Long a, Long b) {
                    return a + b;
                }
            };

    private static final AggregateFunction<Point, Point, Point> POINT_SUM =
            new AggregateFunction<Point, Point, Point>() {
                @Override
                public Point createAccumulator() {
                    return new Point(0, 0);
                }

                @Override
                public Point add(Point value, Point accumulator) {
                    return accumulator.plus(value);
                }

                @Override
                public Point getResult(Point accumulator) {
                    return accumulator;
                }

                @Override
                public Point merge(Point a, Point b) {
                    return a.plus(b);
                }
            };

    /**
     * Row 26's rows are tiny accumulators, not padded blobs like the value/map tests use, so the
     * threshold is smaller too: enough distinct rows still needs to add up to several multiples of
     * this to force repeated L0 flushes.
     */
    @Override
    protected void configureBackend(Configuration conf) {
        conf.setString(SlateDbOptions.SETTINGS_PREFIX + "l0_sst_size_bytes", "16384");
    }

    private AggregatingState<Long, Long> sumAggregatingState(String name) throws Exception {
        return keyedBackend.getOrCreateKeyedState(
                VoidNamespace.INSTANCE,
                VoidNamespaceSerializer.INSTANCE,
                new AggregatingStateDescriptor<>(name, SUM, LongSerializer.INSTANCE));
    }

    // Row 1: aggregatingStateGetReturnsNullWhenAbsent
    @Test
    void getOnAbsentStateReturnsNull() throws Exception {
        AggregatingState<Long, Long> state = sumAggregatingState("a");

        setCurrentContext("record", "k1");
        assertThat(state.get()).isNull();
        drain();
    }

    // Row 2: aggregatingStateClearRemovesRow
    @Test
    void clearRemovesRow() throws Exception {
        AggregatingState<Long, Long> state = sumAggregatingState("a");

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

    // Row 17: aggregatingStateAddOnEmptyCreatesAccumulator
    @Test
    void addOnEmptyCreatesAccumulator() throws Exception {
        AggregatingState<Long, Long> state = sumAggregatingState("a");

        // AbstractAggregatingState.add(): acc == null calls aggregateFunction.createAccumulator()
        // and immediately folds the new value into it - unlike ReducingState, the function runs
        // even on the very first add.
        setCurrentContext("record", "k1");
        state.asyncAdd(7L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).isEqualTo(7L);
        drain();
    }

    // Row 18: aggregatingStateAddAccumulatesViaAggregateFunction
    @Test
    void addAccumulatesViaAggregateFunctionOverManyAdds() throws Exception {
        AggregatingState<Long, Long> state = sumAggregatingState("a");

        // One drain per add, not one drain for all 100: asyncAdd is read-then-write
        // (asyncGetInternal().thenCompose(... asyncUpdateInternal)), and SlateDbStateExecutor reads
        // a wave's requests before any of that same wave's writes commit. Two asyncAdd calls to the
        // same key queued into the same wave both read the pre-wave value, and both write - the
        // second write clobbers the first, silently losing it (same finding as
        // SlateDbReducingStateSemanticsTest's analogous case).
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

    // Row 19: aggregateAddExceptionPreservesPersistedValue
    @Test
    void aggregateFunctionExceptionPreservesPersistedValue() throws Exception {
        AtomicInteger addCalls = new AtomicInteger();
        AggregateFunction<Long, Long, Long> throwsOnThirdAdd =
                new AggregateFunction<Long, Long, Long>() {
                    @Override
                    public Long createAccumulator() {
                        return 0L;
                    }

                    @Override
                    public Long add(Long value, Long accumulator) {
                        if (addCalls.incrementAndGet() == 3) {
                            throw new RuntimeException("boom");
                        }
                        return accumulator + value;
                    }

                    @Override
                    public Long getResult(Long accumulator) {
                        return accumulator;
                    }

                    @Override
                    public Long merge(Long a, Long b) {
                        return a + b;
                    }
                };
        AggregatingState<Long, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new AggregatingStateDescriptor<>("a", throwsOnThirdAdd, LongSerializer.INSTANCE));

        // Unlike ReducingState, AggregatingState.add() calls the function on every add, including
        // the first (it folds into a fresh accumulator instead of skipping the fold). add(1): call
        // #1 -> 1. add(2): call #2 -> 3. add(3): call #3 throws; updateInternal is never reached in
        // that branch, so the persisted value stays at 3.
        setCurrentContext("record", "k1");
        state.add(1L);
        state.add(2L);
        assertThat(state.get()).isEqualTo(3L);

        assertThatThrownBy(() -> state.add(3L)).isInstanceOf(RuntimeException.class);

        assertThat(state.get()).isEqualTo(3L);
        drain();
    }

    // Row 20: reducingStateRoundTripsCustomPojoSerializer, aggregating half
    @Test
    void customPojoSerializerRoundTripsThroughSnapshotAndRestore() throws Exception {
        AggregatingStateDescriptor<Point, Point, Point> descriptor =
                new AggregatingStateDescriptor<>("p", POINT_SUM, PointSerializer.INSTANCE);
        AggregatingState<Point, Point> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        // Two drains, not one: see addAccumulatesViaAggregateFunctionOverManyAdds's comment.
        setCurrentContext("record", "k1");
        state.asyncAdd(new Point(1, 2));
        drain();
        setCurrentContext("record", "k1");
        state.asyncAdd(new Point(3, 4));
        drain();

        snapshotAndRestore(1L);

        AggregatingState<Point, Point> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "k1");
        assertThat(restored.get()).isEqualTo(new Point(4, 6));
        drain();
    }

    // Row 24: reRegisteringSameStateIsIdempotent
    @Test
    void reRegisteringSameStateIsIdempotent() throws Exception {
        AggregatingStateDescriptor<Long, Long, Long> descriptor =
                new AggregatingStateDescriptor<>("a", SUM, LongSerializer.INSTANCE);
        AggregatingState<Long, Long> first =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        AggregatingState<Long, Long> second =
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

    // Row 25: aggregatingStateSchemaRoundTripsThroughWriteAndRead
    @Test
    void schemaRoundTripsThroughSnapshotAndRestore() throws Exception {
        AggregatingStateDescriptor<Long, Long, Long> descriptor =
                new AggregatingStateDescriptor<>("a", SUM, LongSerializer.INSTANCE);
        AggregatingState<Long, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncAdd(3L);
        drain();
        setCurrentContext("record", "k1");
        state.asyncAdd(4L);
        drain();

        snapshotAndRestore(1L);

        AggregatingState<Long, Long> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "k1");
        assertThat(restored.get()).isEqualTo(7L);
        drain();
    }

    // Row 26: aggregatingReadWriteExceedsFourMemtables
    @Test
    void writesCrossingMemtableFlushesSurviveReads() throws Exception {
        int rowCount = 3000;

        // Long-namespaced, not sumAggregatingState()'s VoidNamespace registration: setNamespace
        // below needs a namespace serializer that actually accepts a Long.
        AggregatingState<Long, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        0L, LongSerializer.INSTANCE, new AggregatingStateDescriptor<>("a", SUM, LongSerializer.INSTANCE));

        // One drain per namespace: see SlateDbReducingStateSemanticsTest's analogous case for why
        // (setCurrentNamespace changes before a queued asyncAdd's chain has actually run resolve
        // against whatever namespace is current at drain(), not the one current at call time).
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
