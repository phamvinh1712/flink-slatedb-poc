package io.slatedb.flink.state;

import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.state.v2.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * COVERAGE-GAP-PLAN.md Phase 2, ValueState rows of the 26-case catalog (rows 1, 3, 24, 25, 26).
 * Rows 21-23 (key/namespace isolation, null-namespace) live in {@link SlateDbStateIsolationTest}
 * instead, one method per kind.
 */
class SlateDbValueStateSemanticsTest extends SlateDbStateTestBase {

    /** Row 26 needs a threshold small enough that a few hundred KB of writes crosses it several times. */
    @Override
    protected void configureBackend(Configuration conf) {
        conf.setString(SlateDbOptions.SETTINGS_PREFIX + "l0_sst_size_bytes", "65536");
    }

    private ValueState<Long> longValueState(String name) throws Exception {
        return keyedBackend.getOrCreateKeyedState(
                VoidNamespace.INSTANCE,
                VoidNamespaceSerializer.INSTANCE,
                new ValueStateDescriptor<>(name, LongSerializer.INSTANCE));
    }

    // Row 1: *StateGetReturnsNullWhenAbsent
    @Test
    void getOnAbsentStateReturnsNull() throws Exception {
        ValueState<Long> state = longValueState("v");

        setCurrentContext("record", "never-written-key");
        assertThat(state.value()).isNull();
        drain();
    }

    // Row 3: Flink contract - what asyncUpdate(null) does.
    @Test
    void updateWithNullErasesLikeClear() throws Exception {
        ValueState<Long> state = longValueState("v");

        setCurrentContext("record", "k1");
        state.asyncUpdate(42L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.value()).isEqualTo(42L);
        drain();

        // Pinned behavior (SlateDbStateExecutor#addToBatch, VALUE_UPDATE case): AbstractValueState
        // sends a VALUE_UPDATE request with a null payload as-is - Flink's own base class does no
        // null-to-clear translation. The backend is what turns it into a delete, the same as clear().
        setCurrentContext("record", "k1");
        state.asyncUpdate(null);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.value()).isNull();
        drain();
    }

    // Row 24: reRegisteringSameStateIsIdempotent
    @Test
    void reRegisteringSameStateIsIdempotent() throws Exception {
        ValueStateDescriptor<Long> descriptor = new ValueStateDescriptor<>("v", LongSerializer.INSTANCE);
        ValueState<Long> first =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        ValueState<Long> second =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        assertThat(second).isSameAs(first);

        setCurrentContext("record", "k1");
        first.asyncUpdate(9L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(second.value()).isEqualTo(9L);
        drain();
    }

    // Row 25: *StateSchemaRoundTripsThroughWriteAndRead
    @Test
    void schemaRoundTripsThroughSnapshotAndRestore() throws Exception {
        ValueStateDescriptor<String> descriptor =
                new ValueStateDescriptor<>("v", StringSerializer.INSTANCE);
        ValueState<String> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncUpdate("hello");
        drain();

        snapshotAndRestore(1L);

        ValueState<String> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "k1");
        assertThat(restored.value()).isEqualTo("hello");
        drain();
    }

    // Row 26: *ReadWriteExceedsFourMemtables
    @Test
    void writesCrossingMemtableFlushesSurviveReads() throws Exception {
        ValueState<String> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ValueStateDescriptor<>("v", StringSerializer.INSTANCE));

        int keyCount = 400;
        String padding = "x".repeat(1000);

        for (int i = 0; i < keyCount; i++) {
            setCurrentContext("record", "key-" + i);
            state.asyncUpdate(padding + i);
            drain();
        }

        for (int i = 0; i < keyCount; i++) {
            setCurrentContext("record", "key-" + i);
            assertThat(state.value()).isEqualTo(padding + i);
            drain();
        }
    }
}
