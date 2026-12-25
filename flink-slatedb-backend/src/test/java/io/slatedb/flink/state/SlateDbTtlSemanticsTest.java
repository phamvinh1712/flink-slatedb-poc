package io.slatedb.flink.state;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.state.StateTtlConfig;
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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;
import org.apache.flink.runtime.state.ttl.TtlTimeProvider;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * COVERAGE-GAP-PLAN.md Phase 6, items 1-4: TTL breadth beyond value state (already covered three
 * ways over elsewhere in this module) and the config-edge pins. On the phase 1 harness
 * ({@link SlateDbStateTestBase}), with a {@link SlateDbStateTestBase.ManualTtlTimeProvider} instead
 * of the wall clock, so expiry is asserted by advancing a counter, not by sleeping.
 *
 * <p>Item 5 (a TTL state surviving both {@code SlateDbRescaleJobTest} rescale directions) and the
 * {@code serializerChangeAcrossRestore} extension are handled separately, not in this file.
 */
class SlateDbTtlSemanticsTest extends SlateDbStateTestBase {

    private final ManualTtlTimeProvider clock = new ManualTtlTimeProvider();

    @Override
    protected TtlTimeProvider ttlTimeProvider() {
        return clock;
    }

    private static StateTtlConfig ttl(Duration lifetime) {
        return StateTtlConfig.newBuilder(lifetime).updateTtlOnCreateAndWrite().neverReturnExpired().build();
    }

    // ==================================================================================
    // Row 1: *StateTtlExpiresFromFlinkAndCobble, per kind (list, map, reducing, aggregating -
    // value state's own TTL is already covered three ways over elsewhere in this module).
    // ==================================================================================

    @Test
    void listStateTtlExpires() throws Exception {
        ListStateDescriptor<Long> descriptor = new ListStateDescriptor<>("l", LongSerializer.INSTANCE);
        descriptor.enableTimeToLive(ttl(Duration.ofMillis(100)));
        ListState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncAddAll(List.of(1L, 2L, 3L));
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).as("before expiry").containsExactly(1L, 2L, 3L);
        drain();

        clock.advance(200);

        setCurrentContext("record", "k1");
        assertThat(state.get()).as("after expiry").isEmpty();
        drain();
    }

    @Test
    void listStateUnexpiredSurvivesSnapshotAndRestore() throws Exception {
        ListStateDescriptor<Long> descriptor = new ListStateDescriptor<>("l", LongSerializer.INSTANCE);
        descriptor.enableTimeToLive(ttl(Duration.ofMillis(100)));
        ListState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncAddAll(List.of(1L, 2L, 3L));
        drain();

        clock.advance(10);
        snapshotAndRestore(1L);

        ListState<Long> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "k1");
        assertThat(restored.get()).containsExactly(1L, 2L, 3L);
        drain();
    }

    @Test
    void mapStateTtlExpires() throws Exception {
        MapStateDescriptor<String, Long> descriptor =
                new MapStateDescriptor<>("m", StringSerializer.INSTANCE, LongSerializer.INSTANCE);
        descriptor.enableTimeToLive(ttl(Duration.ofMillis(100)));
        MapState<String, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncPut("a", 1L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get("a")).as("before expiry").isEqualTo(1L);
        drain();

        clock.advance(200);

        setCurrentContext("record", "k1");
        assertThat(state.get("a")).as("after expiry").isNull();
        drain();
    }

    @Test
    void mapStateUnexpiredSurvivesSnapshotAndRestore() throws Exception {
        MapStateDescriptor<String, Long> descriptor =
                new MapStateDescriptor<>("m", StringSerializer.INSTANCE, LongSerializer.INSTANCE);
        descriptor.enableTimeToLive(ttl(Duration.ofMillis(100)));
        MapState<String, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncPut("a", 1L);
        drain();

        clock.advance(10);
        snapshotAndRestore(1L);

        MapState<String, Long> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "k1");
        assertThat(restored.get("a")).isEqualTo(1L);
        drain();
    }

    @Test
    void reducingStateTtlExpires() throws Exception {
        ReducingStateDescriptor<Long> descriptor =
                new ReducingStateDescriptor<>("r", Long::sum, LongSerializer.INSTANCE);
        descriptor.enableTimeToLive(ttl(Duration.ofMillis(100)));
        ReducingState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncAdd(5L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).as("before expiry").isEqualTo(5L);
        drain();

        clock.advance(200);

        setCurrentContext("record", "k1");
        assertThat(state.get()).as("after expiry").isNull();
        drain();
    }

    @Test
    void reducingStateUnexpiredSurvivesSnapshotAndRestore() throws Exception {
        ReducingStateDescriptor<Long> descriptor =
                new ReducingStateDescriptor<>("r", Long::sum, LongSerializer.INSTANCE);
        descriptor.enableTimeToLive(ttl(Duration.ofMillis(100)));
        ReducingState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncAdd(5L);
        drain();

        clock.advance(10);
        snapshotAndRestore(1L);

        ReducingState<Long> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "k1");
        assertThat(restored.get()).isEqualTo(5L);
        drain();
    }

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

    @Test
    void aggregatingStateTtlExpires() throws Exception {
        AggregatingStateDescriptor<Long, Long, Long> descriptor =
                new AggregatingStateDescriptor<>("a", SUM, LongSerializer.INSTANCE);
        descriptor.enableTimeToLive(ttl(Duration.ofMillis(100)));
        AggregatingState<Long, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncAdd(5L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(state.get()).as("before expiry").isEqualTo(5L);
        drain();

        clock.advance(200);

        setCurrentContext("record", "k1");
        assertThat(state.get()).as("after expiry").isNull();
        drain();
    }

    @Test
    void aggregatingStateUnexpiredSurvivesSnapshotAndRestore() throws Exception {
        AggregatingStateDescriptor<Long, Long, Long> descriptor =
                new AggregatingStateDescriptor<>("a", SUM, LongSerializer.INSTANCE);
        descriptor.enableTimeToLive(ttl(Duration.ofMillis(100)));
        AggregatingState<Long, Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncAdd(5L);
        drain();

        clock.advance(10);
        snapshotAndRestore(1L);

        AggregatingState<Long, Long> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);
        setCurrentContext("record", "k1");
        assertThat(restored.get()).isEqualTo(5L);
        drain();
    }

    // ==================================================================================
    // Row 2: visibility and update-type matrix (value state; the mechanism is shared across
    // kinds, so one kind is enough to pin the three behaviors).
    // ==================================================================================

    @Test
    void returnExpiredIfNotCleanedUpReturnsTheStaleValue() throws Exception {
        ValueStateDescriptor<Long> descriptor = new ValueStateDescriptor<>("v", LongSerializer.INSTANCE);
        descriptor.enableTimeToLive(
                StateTtlConfig.newBuilder(Duration.ofMillis(100))
                        .updateTtlOnCreateAndWrite()
                        .returnExpiredIfNotCleanedUp()
                        .build());
        ValueState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncUpdate(42L);
        drain();

        clock.advance(200);

        setCurrentContext("record", "k1");
        assertThat(state.value())
                .as("returnExpiredIfNotCleanedUp: the read never checks expiry, since nothing sweeps"
                        + " expired values in the background for v2 state (see TrackPerKey's own"
                        + " ttlOf javadoc) - the stale bytes are still there to read")
                .isEqualTo(42L);
        drain();
    }

    @Test
    void onReadAndWriteUpdateTypeIsNotSupportedInStateV2() throws Exception {
        // Empirically found while writing this case, not assumed: the plan's own "OnReadAndWrite
        // refreshes on read" expectation does not hold, because state v2 rejects the update type
        // outright, before any read/write semantics come into play.
        ValueStateDescriptor<Long> descriptor = new ValueStateDescriptor<>("v", LongSerializer.INSTANCE);
        descriptor.enableTimeToLive(
                StateTtlConfig.newBuilder(Duration.ofMillis(100))
                        .updateTtlOnReadAndWrite()
                        .neverReturnExpired()
                        .build());

        assertThatThrownBy(
                        () ->
                                keyedBackend.getOrCreateKeyedState(
                                        VoidNamespace.INSTANCE,
                                        VoidNamespaceSerializer.INSTANCE,
                                        descriptor))
                .as(
                        "TtlStateFactory.createStateAndWrapWithTtlIfEnabled (TtlStateFactory.java:74)"
                                + " rejects OnReadAndWrite for v2 state - a Flink limitation, not"
                                + " something this backend controls. OnCreateAndWrite (pinned in"
                                + " onCreateAndWriteDoesNotRefreshTtlOnRead) is the only update type"
                                + " v2 state actually supports today.")
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("OnReadAndWrite");
    }

    @Test
    void onCreateAndWriteDoesNotRefreshTtlOnRead() throws Exception {
        ValueStateDescriptor<Long> descriptor = new ValueStateDescriptor<>("v", LongSerializer.INSTANCE);
        descriptor.enableTimeToLive(
                StateTtlConfig.newBuilder(Duration.ofMillis(100))
                        .updateTtlOnCreateAndWrite()
                        .neverReturnExpired()
                        .build());
        ValueState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, descriptor);

        setCurrentContext("record", "k1");
        state.asyncUpdate(42L);
        drain();

        clock.advance(60);
        setCurrentContext("record", "k1");
        assertThat(state.value()).as("still fresh at 60ms of 100ms").isEqualTo(42L);
        drain();

        // OnCreateAndWrite means that read did NOT reset the clock, so the original write's TTL
        // (100ms) has now elapsed (60ms + 60ms = 120ms since the write).
        clock.advance(60);
        setCurrentContext("record", "k1");
        assertThat(state.value())
                .as("the read at 60ms should NOT have refreshed the TTL, so it is expired by now")
                .isNull();
        drain();
    }

    // ==================================================================================
    // Row 3: TTL config change across restore - pin whatever happens today.
    // ==================================================================================

    @Test
    void ttlConfigChangeAcrossRestoreAppliesSilently() throws Exception {
        ValueStateDescriptor<Long> hourTtl = new ValueStateDescriptor<>("v", LongSerializer.INSTANCE);
        hourTtl.enableTimeToLive(
                StateTtlConfig.newBuilder(Duration.ofHours(1))
                        .updateTtlOnCreateAndWrite()
                        .neverReturnExpired()
                        .build());
        ValueState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, hourTtl);

        setCurrentContext("record", "k1");
        state.asyncUpdate(42L);
        drain();

        snapshotAndRestore(1L);

        // Same state name, a one-minute TTL this time. Nothing stores or checks the previous
        // config (DESIGN-GAP-PLAN.md Phase 3's serializer/schema metadata does not exist yet), so
        // this is pinning today's silent-apply behavior, not asserting it is correct.
        ValueStateDescriptor<Long> minuteTtl = new ValueStateDescriptor<>("v", LongSerializer.INSTANCE);
        minuteTtl.enableTimeToLive(
                StateTtlConfig.newBuilder(Duration.ofMinutes(1))
                        .updateTtlOnCreateAndWrite()
                        .neverReturnExpired()
                        .build());
        ValueState<Long> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, minuteTtl);

        setCurrentContext("record", "k1");
        assertThat(restored.value())
                .as("the new (shorter) TTL config applies with no rejection and no migration error")
                .isEqualTo(42L);
        drain();

        // Prove it is really the NEW config in effect, not a leftover of the old one: advance past
        // the new one-minute TTL (but nowhere near the old one-hour TTL) and confirm expiry.
        clock.advance(Duration.ofMinutes(2).toMillis());
        setCurrentContext("record", "k1");
        assertThat(restored.value())
                .as("expired under the new 1-minute config well before the old 1-hour one ever would")
                .isNull();
        drain();
    }

    // ==================================================================================
    // Row 4: TTL-vs-non-TTL restore, from ForSt's testRestoreTtlAndRegisterNonTtlStateCompatFailure
    // - pin today's behavior (no rejection yet).
    // ==================================================================================

    @Test
    void restoringTtlStateAsNonTtlStateReadsTheEmbeddedTimestampAsGarbage() throws Exception {
        // A distinctive, non-zero clock value, so the garbage this test pins cannot be confused
        // with a coincidental zero or with the real value (42).
        clock.set(12_345L);

        ValueStateDescriptor<Long> withTtl = new ValueStateDescriptor<>("v", LongSerializer.INSTANCE);
        withTtl.enableTimeToLive(
                StateTtlConfig.newBuilder(Duration.ofMillis(100))
                        .updateTtlOnCreateAndWrite()
                        .neverReturnExpired()
                        .build());
        ValueState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, withTtl);

        setCurrentContext("record", "k1");
        state.asyncUpdate(42L);
        drain();

        snapshotAndRestore(1L);

        // Same state name, no TTL config this time - no schema/compatibility check exists yet
        // (DESIGN-GAP-PLAN.md Phase 3 again), so there is no rejection. But there is also no
        // "it just works": TtlStateFactory's TTL wrapper prefixes the stored bytes with an
        // 8-byte write timestamp, and a plain LongSerializer over the same bytes reads only the
        // first 8 bytes back - the timestamp, not the value. Empirically confirmed: the read
        // below returns 12345 (this test's clock value at the write), not 42.
        ValueStateDescriptor<Long> withoutTtl = new ValueStateDescriptor<>("v", LongSerializer.INSTANCE);
        ValueState<Long> restored =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE, VoidNamespaceSerializer.INSTANCE, withoutTtl);

        setCurrentContext("record", "k1");
        assertThat(restored.value())
                .as(
                        "reads the embedded write-timestamp as if it were the value, not 42 and not a"
                                + " rejection - a silent-garbage pin, expected to become a"
                                + " StateMigrationException once Phase 3 lands")
                .isEqualTo(12_345L);
        drain();
    }
}
