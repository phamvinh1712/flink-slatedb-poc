package io.slatedb.flink.state;

import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.state.v2.ValueStateDescriptor;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.SnapshotResult;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * COVERAGE-GAP-PLAN.md Phase 4, items 1-3: {@code notifyCheckpointComplete}/{@code Aborted}
 * semantics at the {@link SlateDbKeyedStateBackend} level, on the phase 1 harness rather than
 * {@code SlateDbCheckpointLifecycleTest}'s {@link SlateDbResource}-only style - that file's own
 * javadoc scopes it to what a job cannot reach on purpose (wall-clock expiry, orphan sweeps); these
 * cases are the pin/retention bookkeeping notify callbacks drive, which the harness already builds
 * a real backend for. Item 4 (path reuse after a clean close) stayed in
 * {@code SlateDbCheckpointLifecycleTest} instead, since it is genuinely {@code SlateDbResource}
 * territory, matching that file's existing {@code restartInPlace}.
 *
 * <p>None of {@code pendingCheckpoints}/{@code completedCheckpoints} are reachable without
 * reflection, so "the pin is gone" is checked behaviorally throughout: restoring from a handle
 * whose checkpoint should have been deleted must fail, and the backend must keep working
 * afterward either way.
 */
class SlateDbCheckpointNotificationTest extends SlateDbStateTestBase {

    private int numRetainedCheckpoints = 1;

    @Override
    protected void configureBackend(Configuration conf) {
        conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, numRetainedCheckpoints);
    }

    private ValueState<Long> longValueState(String name) throws Exception {
        return keyedBackend.getOrCreateKeyedState(
                VoidNamespace.INSTANCE,
                VoidNamespaceSerializer.INSTANCE,
                new ValueStateDescriptor<>(name, LongSerializer.INSTANCE));
    }

    private SnapshotResult<KeyedStateHandle> snapshot(long checkpointId) throws Exception {
        return keyedBackend
                .snapshot(checkpointId, checkpointId, null, CheckpointOptions.forCheckpointWithDefaultLocation())
                .get();
    }

    // Row 1: abortedCheckpointExpiresPublishedShardSnapshot
    @Test
    void abortReleasesThePin() throws Exception {
        setCurrentContext("record", "k1");
        ValueState<Long> state = longValueState("v");
        state.asyncUpdate(1L);
        drain();

        SnapshotResult<KeyedStateHandle> aborted = snapshot(1L);
        keyedBackend.notifyCheckpointAborted(1L);

        // Aborting checkpoint 1 must not block checkpoint 2's ordinary complete cycle.
        setCurrentContext("record", "k1");
        state.asyncUpdate(2L);
        drain();
        SnapshotResult<KeyedStateHandle> completed = snapshot(2L);
        keyedBackend.notifyCheckpointComplete(2L);

        restoreFrom(completed.getJobManagerOwnedSnapshot());
        ValueState<Long> restoredState = longValueState("v");
        setCurrentContext("record", "k1");
        assertThat(restoredState.value()).isEqualTo(2L);
        drain();

        // The aborted checkpoint's own pin must be gone - restoring from it must fail rather
        // than quietly succeed with data nobody confirmed.
        assertThatThrownBy(() -> restoreFrom(aborted.getJobManagerOwnedSnapshot())).isNotNull();
    }

    // Row 2 (num-retained=1, the default): out-of-order completion subsumes the earlier checkpoint.
    @Test
    void outOfOrderCompletionSubsumesTheEarlierCheckpointAtDefaultRetention() throws Exception {
        setCurrentContext("record", "k1");
        ValueState<Long> state = longValueState("v");
        state.asyncUpdate(1L);
        drain();
        SnapshotResult<KeyedStateHandle> checkpointN = snapshot(1L);

        setCurrentContext("record", "k1");
        state.asyncUpdate(2L);
        drain();
        SnapshotResult<KeyedStateHandle> checkpointN1 = snapshot(2L);

        // Flink does not guarantee a notify call per checkpoint - only that a later one implies
        // every earlier pending one also succeeded. N's own notify never arrives.
        keyedBackend.notifyCheckpointComplete(2L);

        restoreFrom(checkpointN1.getJobManagerOwnedSnapshot());
        ValueState<Long> restoredState = longValueState("v");
        setCurrentContext("record", "k1");
        assertThat(restoredState.value()).as("N+1 must be restorable").isEqualTo(2L);
        drain();

        assertThatThrownBy(() -> restoreFrom(checkpointN.getJobManagerOwnedSnapshot()))
                .as("N must be subsumed at the default retention of 1, so its pin is gone")
                .isNotNull();
    }

    // Row 2 (num-retained=2): the second-newest retained checkpoint survives - the exact
    // DESIGN-GAP-PLAN.md Phase 2 headMap regression this backend's savepoint fix rewrote.
    @Test
    void outOfOrderCompletionKeepsBothCheckpointsAtRetentionTwo() throws Exception {
        numRetainedCheckpoints = 2;
        keyedBackend.close();
        keyedBackend = createBackend(env, Collections.emptyList());
        wireExecutionController();

        setCurrentContext("record", "k1");
        ValueState<Long> state = longValueState("v");
        state.asyncUpdate(1L);
        drain();
        SnapshotResult<KeyedStateHandle> checkpointN = snapshot(1L);

        setCurrentContext("record", "k1");
        state.asyncUpdate(2L);
        drain();
        SnapshotResult<KeyedStateHandle> checkpointN1 = snapshot(2L);

        keyedBackend.notifyCheckpointComplete(2L);

        restoreFrom(checkpointN.getJobManagerOwnedSnapshot());
        ValueState<Long> restoredFromN = longValueState("v");
        setCurrentContext("record", "k1");
        assertThat(restoredFromN.value())
                .as("N must survive at num-retained=2, unlike the default-retention case")
                .isEqualTo(1L);
        drain();

        restoreFrom(checkpointN1.getJobManagerOwnedSnapshot());
        ValueState<Long> restoredFromN1 = longValueState("v");
        setCurrentContext("record", "k1");
        assertThat(restoredFromN1.value()).as("N+1 is restorable too").isEqualTo(2L);
        drain();
    }

    private ValueState<Long> stateOnBackendRetainingTwo() throws Exception {
        numRetainedCheckpoints = 2;
        keyedBackend.close();
        keyedBackend = createBackend(env, Collections.emptyList());
        wireExecutionController();
        return longValueState("v");
    }

    private SnapshotResult<KeyedStateHandle> updateAndSnapshot(ValueState<Long> state, long checkpointId)
            throws Exception {
        setCurrentContext("record", "k1");
        state.asyncUpdate(checkpointId);
        drain();
        return snapshot(checkpointId);
    }

    @Test
    void unconfirmedSnapshotTakesNoRetentionSlotFromACompletedCheckpoint() throws Exception {
        ValueState<Long> state = stateOnBackendRetainingTwo();

        SnapshotResult<KeyedStateHandle> firstCompleted = updateAndSnapshot(state, 1L);
        keyedBackend.notifyCheckpointComplete(1L);
        updateAndSnapshot(state, 2L);
        updateAndSnapshot(state, 3L);
        keyedBackend.notifyCheckpointComplete(3L);

        restoreFrom(firstCompleted.getJobManagerOwnedSnapshot());
        ValueState<Long> restored = longValueState("v");
        setCurrentContext("record", "k1");
        assertThat(restored.value()).isEqualTo(1L);
        drain();
    }

    @Test
    void unconfirmedSnapshotLosesItsPinOnceEveryRetainedCheckpointIsNewer() throws Exception {
        ValueState<Long> state = stateOnBackendRetainingTwo();

        updateAndSnapshot(state, 1L);
        keyedBackend.notifyCheckpointComplete(1L);
        SnapshotResult<KeyedStateHandle> unconfirmed = updateAndSnapshot(state, 2L);
        updateAndSnapshot(state, 3L);
        keyedBackend.notifyCheckpointComplete(3L);
        updateAndSnapshot(state, 4L);
        keyedBackend.notifyCheckpointComplete(4L);

        assertThatThrownBy(() -> restoreFrom(unconfirmed.getJobManagerOwnedSnapshot())).isNotNull();
    }

    // Row 3: snapshot failure leaks nothing.
    //
    // Tried first: pointing the backend's root at a read-only directory before snapshotting a
    // live backend, per the plan's other suggested option. It did not reliably fail - the DB's
    // file handles were already open before the chmod, and POSIX permission checks mostly happen
    // at open/create time, not on writes through an already-open handle, so an in-place chmod
    // after the fact does not reach the checkpoint write. Falling back to the plan's explicitly
    // offered alternative: close the resource out from under a pending checkpoint.
    @Test
    void snapshotAgainstAClosedResourceFailsAndAFreshOneStaysUsable() throws Exception {
        setCurrentContext("record", "k1");
        ValueState<Long> state = longValueState("v");
        state.asyncUpdate(1L);
        drain();

        keyedBackend.close();

        Throwable failure = null;
        try {
            keyedBackend
                    .snapshot(1L, 1L, null, CheckpointOptions.forCheckpointWithDefaultLocation())
                    .get();
        } catch (Exception e) {
            failure = e;
        }
        assertThat(failure)
                .as("a snapshot against a closed resource must fail loudly, not hang or silently succeed")
                .isNotNull();

        // "pendingCheckpoints holds no entry for it" is inferred behaviorally rather than read via
        // reflection: a fresh backend at the same path must serve reads and complete an ordinary
        // checkpoint cycle without anything left over from the failed attempt.
        keyedBackend = createBackend(env, Collections.emptyList());
        wireExecutionController();

        setCurrentContext("record", "k1");
        ValueState<Long> reopened = longValueState("v");
        reopened.asyncUpdate(9L);
        drain();

        setCurrentContext("record", "k1");
        assertThat(reopened.value()).isEqualTo(9L);
        drain();

        SnapshotResult<KeyedStateHandle> recovered = snapshot(2L);
        keyedBackend.notifyCheckpointComplete(2L);
        assertThat(recovered.getJobManagerOwnedSnapshot()).isNotNull();
    }
}
