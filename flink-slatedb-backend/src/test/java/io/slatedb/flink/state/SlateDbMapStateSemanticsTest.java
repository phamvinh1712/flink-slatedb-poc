package io.slatedb.flink.state;

import org.apache.flink.api.common.state.v2.MapState;
import org.apache.flink.api.common.state.v2.MapStateDescriptor;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * COVERAGE-GAP-PLAN.md Phase 2, MapState rows of the 26-case catalog (rows 1, 2, 4-13, 24-26).
 * Rows 21-23 (key/namespace isolation, null-namespace) live in {@link SlateDbStateIsolationTest}.
 */
class SlateDbMapStateSemanticsTest extends SlateDbStateTestBase {

    /** Row 26 needs a threshold small enough that a few hundred KB of writes crosses it several times. */
    @Override
    protected void configureBackend(Configuration conf) {
        conf.setString(SlateDbOptions.SETTINGS_PREFIX + "l0_sst_size_bytes", "65536");
    }

    private MapState<String, Long> longMapState(String name) throws Exception {
        return keyedBackend.getOrCreateKeyedState(
                VoidNamespace.INSTANCE,
                VoidNamespaceSerializer.INSTANCE,
                new MapStateDescriptor<>(name, StringSerializer.INSTANCE, LongSerializer.INSTANCE));
    }

    private static Map<String, Long> toMap(Iterable<Map.Entry<String, Long>> entries) {
        Map<String, Long> out = new HashMap<>();
        for (Map.Entry<String, Long> e : entries) {
            out.put(e.getKey(), e.getValue());
        }
        return out;
    }

    // Row 1: mapStateGetReturnsNullWhenAbsent
    @Test
    void getOnAbsentEntryReturnsNull() throws Exception {
        MapState<String, Long> state = longMapState("m");

        setCurrentContext("record", "k1");
        assertThat(state.get("never-put")).isNull();
        assertThat(state.contains("never-put")).isFalse();
        drain();
    }

    // Row 2: mapStateClearRemovesRow
    @Test
    void clearRemovesAllEntries() throws Exception {
        MapState<String, Long> state = longMapState("m");

        setCurrentContext("record", "k1");
        state.asyncPut("a", 1L);
        state.asyncPut("b", 2L);
        drain();

        setCurrentContext("record", "k1");
        state.asyncClear();
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get("a")).isNull();
        assertThat(state.get("b")).isNull();
        assertThat(state.isEmpty()).isTrue();
        assertThat(state.entries()).isEmpty();
        drain();
    }

    // Row 4: mapStatePresentNullDistinctFromAbsent
    @Test
    void presentNullDistinctFromAbsent() throws Exception {
        MapState<String, Long> state = longMapState("m");

        setCurrentContext("record", "k1");
        state.asyncPut("present-null", null);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get("present-null")).isNull();
        assertThat(state.contains("present-null")).isTrue();
        assertThat(state.get("absent")).isNull();
        assertThat(state.contains("absent")).isFalse();
        drain();
    }

    // Row 5: mapStatePutAllAcceptsNullValues
    @Test
    void putAllAcceptsNullValues() throws Exception {
        MapState<String, Long> state = longMapState("m");

        Map<String, Long> batch = new HashMap<>();
        batch.put("a", 1L);
        batch.put("present-null", null);

        setCurrentContext("record", "k1");
        state.asyncPutAll(batch);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get("a")).isEqualTo(1L);
        assertThat(state.get("present-null")).isNull();
        assertThat(state.contains("present-null")).isTrue();
        drain();
    }

    // Row 6: mapStateIteratorYieldsPresentNullEntries
    @Test
    void iteratorYieldsPresentNullEntryExactlyOnce() throws Exception {
        MapState<String, Long> state = longMapState("m");

        setCurrentContext("record", "k1");
        state.asyncPut("a", 1L);
        state.asyncPut("present-null", null);
        drain();

        setCurrentContext("record", "k1");
        Map<String, Long> expected = new HashMap<>();
        expected.put("a", 1L);
        expected.put("present-null", null);
        assertThat(toMap(state.entries())).isEqualTo(expected);
        drain();
    }

    // Row 7: mapStateRemoveAndClearWorkOnPresentNullRows
    @Test
    void removeAndClearWorkOnPresentNullRows() throws Exception {
        MapState<String, Long> state = longMapState("m");

        setCurrentContext("record", "k1");
        state.asyncPut("present-null", null);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.contains("present-null")).isTrue();
        state.asyncRemove("present-null");
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.contains("present-null")).isFalse();

        state.asyncPut("present-null", null);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.contains("present-null")).isTrue();
        state.asyncClear();
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.contains("present-null")).isFalse();
        drain();
    }

    // Row 8: mapStatePresentNullRowSurvivesCobbleNativeCheckpoint
    @Test
    void presentNullRowSurvivesSnapshotAndRestore() throws Exception {
        MapStateDescriptor<String, Long> descriptor =
                new MapStateDescriptor<>("m", StringSerializer.INSTANCE, LongSerializer.INSTANCE);
        MapState<String, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncPut("present-null", null);
        drain();

        snapshotAndRestore(1L);

        MapState<String, Long> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "k1");
        assertThat(restored.get("present-null")).isNull();
        assertThat(restored.contains("present-null")).isTrue();
        drain();
    }

    private MapState<String, Long> longNamespacedMapState(String name) throws Exception {
        return keyedBackend.getOrCreateKeyedState(
                0L,
                LongSerializer.INSTANCE,
                new MapStateDescriptor<>(name, StringSerializer.INSTANCE, LongSerializer.INSTANCE));
    }

    // Row 9: mapStateIsEmptyFiltersOtherNamespacesBeforeReturning
    @Test
    void isEmptyConfinedToNamespace() throws Exception {
        MapState<String, Long> state = longNamespacedMapState("m");

        setCurrentContext("record", "k1");
        setNamespace(state, 1L);
        state.asyncPut("a", 1L);
        drain();

        setCurrentContext("record", "k1");
        setNamespace(state, 2L);
        assertThat(state.isEmpty()).isTrue();
        drain();
    }

    // Row 10: mapStateIterationAndClearStayWithinNamespace
    @Test
    void iterationAndClearStayWithinNamespace() throws Exception {
        MapState<String, Long> state = longNamespacedMapState("m");

        setCurrentContext("record", "k1");
        setNamespace(state, 1L);
        state.asyncPut("a", 1L);
        drain();

        setCurrentContext("record", "k1");
        setNamespace(state, 2L);
        state.asyncPut("b", 2L);
        drain();

        setCurrentContext("record", "k1");
        setNamespace(state, 1L);
        assertThat(toMap(state.entries())).isEqualTo(Map.of("a", 1L));
        state.asyncClear();
        drain();

        setCurrentContext("record", "k1");
        setNamespace(state, 1L);
        assertThat(state.isEmpty()).isTrue();

        setNamespace(state, 2L);
        assertThat(toMap(state.entries())).isEqualTo(Map.of("b", 2L));
        drain();
    }

    // Row 11: ours - SlateDbMapIterator pages at 128
    @Test
    void iteratorPageBoundariesReturnEachEntryExactlyOnce() throws Exception {
        MapState<String, Long> state = longMapState("m");

        for (int count : new int[] {127, 128, 129, 300}) {
            String key = "count-" + count;

            setCurrentContext("record", key);
            for (int i = 0; i < count; i++) {
                state.asyncPut("uk-" + i, (long) i);
            }
            drain();

            setCurrentContext("record", key);
            Set<Long> seen = new LinkedHashSet<>();
            for (Map.Entry<String, Long> e : state.entries()) {
                assertThat(seen.add(e.getValue()))
                        .as("entry uk-%d duplicated for count=%d", e.getValue(), count)
                        .isTrue();
            }
            assertThat(seen).as("count=%d", count).hasSize(count);
            drain();
        }
    }

    // Row 12: serializeMapKeyNamespaceAndUserKeyUsesKeyAndNamespaceLengthSuffixes (projection half)
    @Test
    void keysAndValuesProjectCorrectly() throws Exception {
        MapState<String, Long> state = longMapState("m");

        setCurrentContext("record", "k1");
        state.asyncPut("a", 1L);
        state.asyncPut("b", 2L);
        state.asyncPut("c", 3L);
        drain();

        setCurrentContext("record", "k1");
        Map<String, Long> expected = toMap(state.entries());
        assertThat(state.keys()).containsExactlyInAnyOrderElementsOf(expected.keySet());
        assertThat(state.values()).containsExactlyInAnyOrderElementsOf(expected.values());
        drain();
    }

    // Row 13: serializeMapKeyNamespaceAndUserKeyUsesKeyAndNamespaceLengthSuffixes (variable-length half)
    @Test
    void variableLengthUserKeysDoNotCrossRead() throws Exception {
        MapState<String, Long> state = longMapState("m");
        String longKey = "a".repeat(200);

        setCurrentContext("record", "k1");
        state.asyncPut("", 0L);
        state.asyncPut("a", 1L);
        state.asyncPut(longKey, 200L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get("")).isEqualTo(0L);
        assertThat(state.get("a")).isEqualTo(1L);
        assertThat(state.get(longKey)).isEqualTo(200L);
        assertThat(toMap(state.entries()))
                .isEqualTo(Map.of("", 0L, "a", 1L, longKey, 200L));
        drain();
    }

    // Row 24: reRegisteringSameStateIsIdempotent
    @Test
    void reRegisteringSameStateIsIdempotent() throws Exception {
        MapStateDescriptor<String, Long> descriptor =
                new MapStateDescriptor<>("m", StringSerializer.INSTANCE, LongSerializer.INSTANCE);
        MapState<String, Long> first =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        MapState<String, Long> second =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        assertThat(second).isSameAs(first);

        setCurrentContext("record", "k1");
        first.asyncPut("a", 1L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(second.get("a")).isEqualTo(1L);
        drain();
    }

    // Row 25: mapStateSchemaRoundTripsThroughWriteAndRead
    @Test
    void schemaRoundTripsThroughSnapshotAndRestore() throws Exception {
        MapStateDescriptor<String, Long> descriptor =
                new MapStateDescriptor<>("m", StringSerializer.INSTANCE, LongSerializer.INSTANCE);
        MapState<String, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncPut("a", 1L);
        state.asyncPut("b", 2L);
        drain();

        snapshotAndRestore(1L);

        MapState<String, Long> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "k1");
        assertThat(toMap(restored.entries())).isEqualTo(Map.of("a", 1L, "b", 2L));
        drain();
    }

    // Row 26: mapReadWriteExceedsFourMemtables
    @Test
    void writesCrossingMemtableFlushesSurviveGetAndIteration() throws Exception {
        MapState<String, String> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new MapStateDescriptor<>("big", StringSerializer.INSTANCE, StringSerializer.INSTANCE));

        int entryCount = 400;
        String padding = "x".repeat(1000);

        setCurrentContext("record", "k1");
        for (int i = 0; i < entryCount; i++) {
            state.asyncPut("uk-" + i, padding + i);
        }
        drain();

        setCurrentContext("record", "k1");
        for (int i = 0; i < entryCount; i++) {
            assertThat(state.get("uk-" + i)).isEqualTo(padding + i);
        }
        Map<String, String> viaIteration = new HashMap<>();
        for (Map.Entry<String, String> e : state.entries()) {
            viaIteration.put(e.getKey(), e.getValue());
        }
        assertThat(viaIteration).hasSize(entryCount);
        for (int i = 0; i < entryCount; i++) {
            assertThat(viaIteration.get("uk-" + i)).isEqualTo(padding + i);
        }
        drain();
    }
}
