package io.slatedb.flink.state;

import org.apache.flink.api.common.functions.AggregateFunction;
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
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * COVERAGE-GAP-PLAN.md Phase 2, rows 21-23: the cross-kind isolation cases, one method per kind
 * per row rather than folded into each kind's own semantics test class. Row 22 is the unit-level
 * regression net for the WINDOW-AGG-FIX-PLAN.md window-aggregation bug; row 23 is the regression
 * net for that plan's step 5 (the defensive null-namespace throw in {@code
 * SlateDbKeyEncoder#resolveNamespace}).
 */
class SlateDbStateIsolationTest extends SlateDbStateTestBase {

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

    private static Map<String, Long> toMap(Iterable<Map.Entry<String, Long>> entries) {
        Map<String, Long> out = new HashMap<>();
        for (Map.Entry<String, Long> e : entries) {
            out.put(e.getKey(), e.getValue());
        }
        return out;
    }

    // ==================================================================================
    // Row 21: key isolation, per kind (*StateKeyIsolation)
    // ==================================================================================

    @Test
    void valueStateKeyIsolation() throws Exception {
        ValueState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ValueStateDescriptor<>("v", LongSerializer.INSTANCE));

        setCurrentContext("record", "keyA");
        state.asyncUpdate(1L);
        drain();
        setCurrentContext("record", "keyB");
        state.asyncUpdate(2L);
        drain();

        setCurrentContext("record", "keyA");
        assertThat(state.value()).isEqualTo(1L);
        drain();
        setCurrentContext("record", "keyB");
        assertThat(state.value()).isEqualTo(2L);
        drain();
    }

    @Test
    void mapStateKeyIsolationIncludingIteration() throws Exception {
        MapState<String, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new MapStateDescriptor<>("m", StringSerializer.INSTANCE, LongSerializer.INSTANCE));

        setCurrentContext("record", "keyA");
        state.asyncPut("x", 1L);
        drain();
        setCurrentContext("record", "keyB");
        state.asyncPut("y", 2L);
        drain();

        setCurrentContext("record", "keyA");
        assertThat(state.get("y")).isNull();
        assertThat(toMap(state.entries())).isEqualTo(Map.of("x", 1L));
        drain();

        setCurrentContext("record", "keyB");
        assertThat(state.get("x")).isNull();
        assertThat(toMap(state.entries())).isEqualTo(Map.of("y", 2L));
        drain();
    }

    @Test
    void listStateKeyIsolation() throws Exception {
        ListState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ListStateDescriptor<>("l", LongSerializer.INSTANCE));

        setCurrentContext("record", "keyA");
        state.asyncAddAll(List.of(1L, 2L));
        drain();
        setCurrentContext("record", "keyB");
        state.asyncAddAll(List.of(3L, 4L));
        drain();

        setCurrentContext("record", "keyA");
        assertThat(state.get()).containsExactly(1L, 2L);
        drain();
        setCurrentContext("record", "keyB");
        assertThat(state.get()).containsExactly(3L, 4L);
        drain();
    }

    @Test
    void reducingStateKeyIsolation() throws Exception {
        ReducingState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ReducingStateDescriptor<>("r", Long::sum, LongSerializer.INSTANCE));

        setCurrentContext("record", "keyA");
        state.asyncAdd(1L);
        drain();
        setCurrentContext("record", "keyB");
        state.asyncAdd(2L);
        drain();

        setCurrentContext("record", "keyA");
        assertThat(state.get()).isEqualTo(1L);
        drain();
        setCurrentContext("record", "keyB");
        assertThat(state.get()).isEqualTo(2L);
        drain();
    }

    @Test
    void aggregatingStateKeyIsolation() throws Exception {
        AggregatingState<Long, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new AggregatingStateDescriptor<>("a", SUM, LongSerializer.INSTANCE));

        setCurrentContext("record", "keyA");
        state.asyncAdd(1L);
        drain();
        setCurrentContext("record", "keyB");
        state.asyncAdd(2L);
        drain();

        setCurrentContext("record", "keyA");
        assertThat(state.get()).isEqualTo(1L);
        drain();
        setCurrentContext("record", "keyB");
        assertThat(state.get()).isEqualTo(2L);
        drain();
    }

    // ==================================================================================
    // Row 22: namespace isolation, per kind (*StateNamespaceIsolation) - the unit-level
    // regression net for the window-aggregation bug (WINDOW-AGG-FIX-PLAN.md).
    // ==================================================================================

    private static final long[] NAMESPACES = {1L, 2L, Long.MIN_VALUE};

    @Test
    void valueStateNamespaceIsolation() throws Exception {
        ValueState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        0L, LongSerializer.INSTANCE, new ValueStateDescriptor<>("v", LongSerializer.INSTANCE));

        setCurrentContext("record", "k1");
        for (int i = 0; i < NAMESPACES.length; i++) {
            setNamespace(state, NAMESPACES[i]);
            state.asyncUpdate((long) (100 + i));
        }
        drain();

        setCurrentContext("record", "k1");
        for (int i = 0; i < NAMESPACES.length; i++) {
            setNamespace(state, NAMESPACES[i]);
            assertThat(state.value()).as("namespace %d", NAMESPACES[i]).isEqualTo((long) (100 + i));
        }
        drain();
    }

    @Test
    void mapStateNamespaceIsolation() throws Exception {
        MapState<String, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        0L,
                        LongSerializer.INSTANCE,
                        new MapStateDescriptor<>("m", StringSerializer.INSTANCE, LongSerializer.INSTANCE));

        setCurrentContext("record", "k1");
        for (int i = 0; i < NAMESPACES.length; i++) {
            setNamespace(state, NAMESPACES[i]);
            state.asyncPut("k", (long) (100 + i));
        }
        drain();

        setCurrentContext("record", "k1");
        for (int i = 0; i < NAMESPACES.length; i++) {
            setNamespace(state, NAMESPACES[i]);
            assertThat(toMap(state.entries())).as("namespace %d", NAMESPACES[i])
                    .isEqualTo(Map.of("k", (long) (100 + i)));
        }
        drain();
    }

    @Test
    void listStateNamespaceIsolation() throws Exception {
        ListState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        0L, LongSerializer.INSTANCE, new ListStateDescriptor<>("l", LongSerializer.INSTANCE));

        setCurrentContext("record", "k1");
        for (int i = 0; i < NAMESPACES.length; i++) {
            setNamespace(state, NAMESPACES[i]);
            state.asyncAddAll(List.of((long) (100 + i), (long) (200 + i)));
        }
        drain();

        setCurrentContext("record", "k1");
        for (int i = 0; i < NAMESPACES.length; i++) {
            setNamespace(state, NAMESPACES[i]);
            assertThat(state.get()).as("namespace %d", NAMESPACES[i])
                    .containsExactly((long) (100 + i), (long) (200 + i));
        }
        drain();
    }

    @Test
    void reducingStateNamespaceIsolation() throws Exception {
        ReducingState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        0L,
                        LongSerializer.INSTANCE,
                        new ReducingStateDescriptor<>("r", Long::sum, LongSerializer.INSTANCE));

        // One drain per namespace: asyncAdd's read-then-write chain finishes its write step inside
        // a deferred callback that runs at drain() time, and that callback resolves "current
        // namespace" as of when it actually runs, not as of when asyncAdd was called. Switching
        // namespace before draining makes every queued add's write land under whatever namespace
        // is current by drain() time (the last one set), not its own.
        for (int i = 0; i < NAMESPACES.length; i++) {
            setCurrentContext("record", "k1");
            setNamespace(state, NAMESPACES[i]);
            state.asyncAdd((long) (100 + i));
            drain();
        }

        for (int i = 0; i < NAMESPACES.length; i++) {
            setCurrentContext("record", "k1");
            setNamespace(state, NAMESPACES[i]);
            assertThat(state.get()).as("namespace %d", NAMESPACES[i]).isEqualTo((long) (100 + i));
            drain();
        }
    }

    @Test
    void aggregatingStateNamespaceIsolation() throws Exception {
        AggregatingState<Long, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        0L, LongSerializer.INSTANCE, new AggregatingStateDescriptor<>("a", SUM, LongSerializer.INSTANCE));

        // One drain per namespace: see reducingStateNamespaceIsolation's comment.
        for (int i = 0; i < NAMESPACES.length; i++) {
            setCurrentContext("record", "k1");
            setNamespace(state, NAMESPACES[i]);
            state.asyncAdd((long) (100 + i));
            drain();
        }

        for (int i = 0; i < NAMESPACES.length; i++) {
            setCurrentContext("record", "k1");
            setNamespace(state, NAMESPACES[i]);
            assertThat(state.get()).as("namespace %d", NAMESPACES[i]).isEqualTo((long) (100 + i));
            drain();
        }
        drain();
    }

    // ==================================================================================
    // Row 23: null namespace on a namespaced state (WINDOW-AGG-FIX-PLAN.md step 5)
    // ==================================================================================

    @Test
    void nullNamespaceOnLongNamespacedStateThrows() throws Exception {
        ValueState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        0L, LongSerializer.INSTANCE, new ValueStateDescriptor<>("v", LongSerializer.INSTANCE));

        setCurrentContext("record", "k1");
        setNamespace(state, null);
        // A sync call routes through AsyncExecutionController#insertActiveBuffer ->
        // SlateDbStateExecutor#executeRequestSync, which wraps any failure in its own
        // "Synchronous state request failed" RuntimeException - resolveNamespace's
        // IllegalStateException is the root cause, not the direct exception type.
        assertThatThrownBy(state::value).hasRootCauseInstanceOf(IllegalStateException.class);
        // Not drain(): see releaseContextWithoutDraining's javadoc - a sync call that fails after
        // reaching executeRequestSync leaves drainInflightRecords waiting for a notification that
        // never arrives (observed intermittently: fast in isolation, hangs alongside other classes).
        releaseContextWithoutDraining();
    }

    @Test
    void nullNamespaceOnVoidNamespaceStateSucceeds() throws Exception {
        ValueState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ValueStateDescriptor<>("v", LongSerializer.INSTANCE));

        // A VoidNamespace state's current namespace is legitimately null here - real Flink usage
        // never calls setCurrentNamespace for one either. SlateDbKeyEncoder#resolveNamespace's
        // fallback to defaultNamespace for a VoidNamespaceSerializer is exactly what makes that work.
        setCurrentContext("record", "k1");
        setNamespace(state, null);
        assertThat(state.value()).isNull();
        drain();
    }
}
