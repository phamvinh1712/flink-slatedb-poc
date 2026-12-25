package io.slatedb.flink.state;

import org.apache.flink.api.common.state.v2.ListState;
import org.apache.flink.api.common.state.v2.ListStateDescriptor;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * COVERAGE-GAP-PLAN.md Phase 2, ListState rows of the 26-case catalog (rows 1, 2, 14-16, 24-26).
 * Rows 21-23 (key/namespace isolation, null-namespace) live in {@link SlateDbStateIsolationTest}.
 */
class SlateDbListStateSemanticsTest extends SlateDbStateTestBase {

    /** Row 26 needs a threshold small enough that a few hundred KB of writes crosses it several times. */
    @Override
    protected void configureBackend(Configuration conf) {
        conf.setString(SlateDbOptions.SETTINGS_PREFIX + "l0_sst_size_bytes", "65536");
    }

    private ListState<Long> longListState(String name) throws Exception {
        return keyedBackend.getOrCreateKeyedState(
                VoidNamespace.INSTANCE,
                VoidNamespaceSerializer.INSTANCE,
                new ListStateDescriptor<>(name, LongSerializer.INSTANCE));
    }

    // Row 1: listStateGetReturnsNullWhenAbsent - except for lists the pinned contract is empty,
    // not null (SlateDbStateExecutor#issueGet LIST_GET: "An unset list must read as empty rather
    // than null, since user code iterates the result").
    @Test
    void getOnAbsentStateReturnsEmptyNotNull() throws Exception {
        ListState<Long> state = longListState("l");

        setCurrentContext("record", "never-written-key");
        assertThat(state.get()).isNotNull().isEmpty();
        drain();
    }

    // Row 2: listStateClearRemovesRow
    @Test
    void clearRemovesRow() throws Exception {
        ListState<Long> state = longListState("l");

        setCurrentContext("record", "k1");
        state.asyncAddAll(List.of(1L, 2L, 3L));
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).containsExactly(1L, 2L, 3L);
        state.asyncClear();
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).isEmpty();
        drain();
    }

    // Row 14: Flink contract - what an empty update does.
    @Test
    void updateWithEmptyListClearsRatherThanStoringEmptyBlob() throws Exception {
        ListState<Long> state = longListState("l");

        setCurrentContext("record", "k1");
        state.asyncAddAll(List.of(1L, 2L));
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).containsExactly(1L, 2L);

        // Pinned behavior (SlateDbStateExecutor#addToBatch, LIST_UPDATE case): an empty or null
        // list is treated as an erase, the same as clear() - not a stored zero-element blob.
        state.asyncUpdate(List.of());
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).isEmpty();
        drain();
    }

    // Row 15: listAddAllNullElementDoesNotPartiallyWrite
    @Test
    void addAllWithNullElementFailsWithoutPartiallyWriting() throws Exception {
        ListState<Long> state = longListState("l");

        setCurrentContext("record", "k1");
        state.asyncAddAll(List.of(1L, 2L));
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).containsExactly(1L, 2L);

        // SlateDbListState#serializeValue serializes every element in a loop with no null guard;
        // it throws partway through the merged (old + new) list, before SlateDbStateExecutor's
        // addToBatch ever calls mutate() for this request, so the previously committed blob for
        // this key is untouched.
        assertThatThrownBy(() -> state.addAll(Arrays.asList(3L, null, 4L)))
                .isInstanceOf(RuntimeException.class);

        assertThat(state.get()).containsExactly(1L, 2L);
        // Not drain(): see releaseContextWithoutDraining's javadoc. The failed addAll already
        // completed synchronously (executeRequestSync's own single-request batch); drain() would
        // wait forever for a mailbox notification that call never sends.
        releaseContextWithoutDraining();
    }

    // Row 16: base semantics - add on absent, then add-then-addAll ordering.
    @Test
    void addOnAbsentCreatesSingleElementListThenPreservesOrdering() throws Exception {
        ListState<Long> state = longListState("l");

        setCurrentContext("record", "k1");
        state.asyncAdd(1L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).containsExactly(1L);

        state.asyncAddAll(List.of(2L, 3L));
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).containsExactly(1L, 2L, 3L);
        drain();
    }

    // Row 24: reRegisteringSameStateIsIdempotent
    @Test
    void reRegisteringSameStateIsIdempotent() throws Exception {
        ListStateDescriptor<Long> descriptor = new ListStateDescriptor<>("l", LongSerializer.INSTANCE);
        ListState<Long> first =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        ListState<Long> second =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        assertThat(second).isSameAs(first);

        setCurrentContext("record", "k1");
        first.asyncAdd(9L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(second.get()).containsExactly(9L);
        drain();
    }

    // Row 25: listStateSchemaRoundTripsThroughWriteAndRead
    @Test
    void schemaRoundTripsThroughSnapshotAndRestore() throws Exception {
        ListStateDescriptor<Long> descriptor = new ListStateDescriptor<>("l", LongSerializer.INSTANCE);
        ListState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncAddAll(List.of(1L, 2L, 3L));
        drain();

        snapshotAndRestore(1L);

        ListState<Long> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "k1");
        assertThat(restored.get()).containsExactly(1L, 2L, 3L);
        drain();
    }

    // Row 26: listReadWriteExceedsFourMemtables
    @Test
    void writesCrossingMemtableFlushesSurviveReads() throws Exception {
        ListState<Long> state = longListState("l");
        int keyCount = 500;
        int elementsPerKey = 50;

        for (int k = 0; k < keyCount; k++) {
            setCurrentContext("record", "key-" + k);
            List<Long> elements = new ArrayList<>();
            for (int i = 0; i < elementsPerKey; i++) {
                elements.add((long) (k * 1000 + i));
            }
            state.asyncAddAll(elements);
            drain();
        }

        for (int k = 0; k < keyCount; k++) {
            setCurrentContext("record", "key-" + k);
            List<Long> expected = new ArrayList<>();
            for (int i = 0; i < elementsPerKey; i++) {
                expected.add((long) (k * 1000 + i));
            }
            assertThat(state.get()).containsExactlyElementsOf(expected);
            drain();
        }
    }
}
