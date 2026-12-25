package io.slatedb.flink.state;

import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.state.v2.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Proves {@link SlateDbStateTestBase} itself works (COVERAGE-GAP-PLAN.md Phase 1 step 4), before
 * phase 2 builds ~26 semantics cases on top of it: one value-state write/read round trip, one
 * snapshot-and-restore round trip.
 */
class SlateDbStateTestBaseSmokeTest extends SlateDbStateTestBase {

    @Test
    void valueStateWriteThenRead() throws Exception {
        ValueState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ValueStateDescriptor<>("counter", LongSerializer.INSTANCE));

        setCurrentContext("record", "key1");
        state.asyncUpdate(42L);
        drain();

        setCurrentContext("record", "key1");
        assertThat(state.value()).isEqualTo(42L);
        drain();
    }

    @Test
    void snapshotAndRestoreRoundTrip() throws Exception {
        ValueStateDescriptor<Long> descriptor =
                new ValueStateDescriptor<>("counter", LongSerializer.INSTANCE);
        ValueState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "key1");
        state.asyncUpdate(7L);
        drain();

        snapshotAndRestore(1L);

        ValueState<Long> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "key1");
        assertThat(restored.value()).isEqualTo(7L);
        drain();
    }
}
