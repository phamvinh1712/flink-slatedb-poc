package io.slatedb.flink.state;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.state.v2.AggregatingStateDescriptor;
import org.apache.flink.api.common.state.v2.MapStateDescriptor;
import org.apache.flink.api.common.state.v2.ReducingStateDescriptor;
import org.apache.flink.api.common.state.v2.State;
import org.apache.flink.api.common.state.v2.StateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.asyncprocessing.StateExecutor;
import org.apache.flink.runtime.asyncprocessing.StateRequestHandler;
import org.apache.flink.runtime.checkpoint.CheckpointOptions;
import org.apache.flink.runtime.state.AsyncKeyedStateBackend;
import org.apache.flink.runtime.state.CheckpointStreamFactory;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupedInternalPriorityQueue;
import org.apache.flink.runtime.state.Keyed;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.PriorityComparable;
import org.apache.flink.runtime.state.SnapshotResult;
import org.apache.flink.runtime.state.heap.HeapPriorityQueueElement;
import org.apache.flink.runtime.state.heap.HeapPriorityQueueSetFactory;
import org.apache.flink.runtime.state.ttl.TtlTimeProvider;
import org.apache.flink.runtime.state.v2.internal.InternalKeyedState;
import org.apache.flink.runtime.state.v2.ttl.TtlStateFactory;
import org.apache.flink.util.FlinkRuntimeException;
import org.apache.flink.util.IOUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * A {@code KeyedStateBackend} over SlateDB, on Flink's async state path only. SlateDB reads can reach
 * the object store, so a synchronous backend would block the mailbox thread on every one of them;
 * Flink 2.x's {@code AsyncKeyedStateBackend} keeps a batch in flight while records keep arriving, and
 * an operator with no async implementation never reaches this class, since
 * {@code SlateDbStateBackend}'s sync {@code createKeyedStateBackend} throws first. Timers stay on the
 * heap until a range scan per watermark over SlateDB's keyspace is measured.
 *
 * @param <K> the key type
 */
public class SlateDbKeyedStateBackend<K> implements AsyncKeyedStateBackend<K> {

    private static final Logger LOG = LoggerFactory.getLogger(SlateDbKeyedStateBackend.class);

    private final SlateDbResource resource;
    private final SlateDbKeyEncoder keyEncoder;
    private final TypeSerializer<K> keySerializer;
    private final KeyGroupRange keyGroupRange;
    private final ExecutionConfig executionConfig;
    private final HeapPriorityQueueSetFactory priorityQueueFactory;
    private final int maxInFlightReads;

    /**
     * The clock TTL reads. Flink's {@code TtlStateFactory} wraps every value in a {@code TtlValue}
     * carrying this provider's timestamp, and drops it on read once older than the configured
     * lifetime; expiry never touches SlateDB.
     */
    private final TtlTimeProvider ttlTimeProvider;

    /** States by name, so a second {@code getOrCreateKeyedState} hands back the same object. */
    private final Map<String, InternalKeyedState<K, ?, ?>> statesByName = new HashMap<>();

    /**
     * Name to numeric state id, the id that goes into the key, not the name. Seeded from the restore,
     * so a state keeps the id its existing keys carry, including names this run hasn't registered yet
     * (an id already on disk must never be handed to a different state).
     */
    private final Map<String, Integer> stateIdsByName = new HashMap<>();

    /** Next id {@link #stateIdFor} hands to a name it has not seen, seeded above the highest restored id. */
    private int nextStateId;

    /**
     * Timer elements a canonical import decoded but never wrote to SlateDB, by state name; consumed
     * (removed) the first time {@link #create} builds that name's heap queue for this run, so a
     * second {@code create()} call for the same name never re-adds them. Empty outside a canonical
     * restore.
     */
    private final Map<String, List<Object>> timerStash;

    /**
     * Regular-checkpoint slate ids Flink hasn't confirmed yet, oldest first. A savepoint is never
     * inserted here (see {@link #snapshot}), so a later checkpoint completing can't unpin it.
     */
    private final NavigableMap<Long, String> pendingCheckpoints = new TreeMap<>();

    /**
     * Slate ids Flink has confirmed, oldest first, moved here from {@link #pendingCheckpoints} on
     * {@link #notifyCheckpointComplete}. Unpinned once there are more than
     * {@link #numRetainedCheckpoints} of them.
     */
    private final NavigableMap<Long, String> completedCheckpoints = new TreeMap<>();

    /** {@code state.checkpoints.num-retained}. How many completed checkpoints stay pinned at once. */
    private final int numRetainedCheckpoints;

    private StateRequestHandler stateRequestHandler;
    private SlateDbStateExecutor stateExecutor;

    /**
     * Volatile: cancellation disposes the backend from two threads (task thread unwinding, Canceler
     * thread), and without it the second one repeats the whole shutdown.
     */
    private volatile boolean disposed;

    SlateDbKeyedStateBackend(
            SlateDbResource resource,
            SlateDbKeyEncoder keyEncoder,
            TypeSerializer<K> keySerializer,
            KeyGroupRange keyGroupRange,
            int numberOfKeyGroups,
            ExecutionConfig executionConfig,
            TtlTimeProvider ttlTimeProvider,
            int maxInFlightReads,
            int numRetainedCheckpoints) {
        this.resource = resource;
        this.keyEncoder = keyEncoder;
        this.keySerializer = keySerializer;
        this.keyGroupRange = keyGroupRange;
        this.executionConfig = executionConfig;
        this.ttlTimeProvider = ttlTimeProvider;
        this.maxInFlightReads = maxInFlightReads;
        this.numRetainedCheckpoints = numRetainedCheckpoints;
        this.priorityQueueFactory =
                new HeapPriorityQueueSetFactory(keyGroupRange, numberOfKeyGroups, 128);
        this.stateIdsByName.putAll(resource.getRestoredStateIds());
        this.nextStateId =
                stateIdsByName.values().stream().mapToInt(Integer::intValue).max().orElse(0) + 1;
        this.timerStash = resource.getTimerStash();
    }

    @Override
    public void setup(StateRequestHandler stateRequestHandler) {
        this.stateRequestHandler = stateRequestHandler;
    }

    @SuppressWarnings("unchecked")
    @Override
    public <N, S extends State, SV> S getOrCreateKeyedState(
            N defaultNamespace,
            TypeSerializer<N> namespaceSerializer,
            StateDescriptor<SV> stateDesc)
            throws Exception {
        InternalKeyedState<K, ?, ?> existing = statesByName.get(stateDesc.getStateId());
        if (existing != null) {
            return (S) existing;
        }
        // TtlStateFactory reads stateDesc.getSerializer() itself to build its TTL-wrapping serializer,
        // before calling back into createStateInternal below (the only other place this ran, too late
        // for TtlStateFactory's own use). Idempotent ("UnlessSet"), so calling it again is harmless.
        stateDesc.initializeSerializerUnlessSet(executionConfig);
        S state =
                TtlStateFactory.createStateAndWrapWithTtlIfEnabled(
                        defaultNamespace, namespaceSerializer, stateDesc, this, ttlTimeProvider);
        statesByName.put(stateDesc.getStateId(), (InternalKeyedState<K, ?, ?>) state);
        return state;
    }

    @SuppressWarnings("unchecked")
    @Override
    public <N, S extends InternalKeyedState, SV> S createStateInternal(
            N defaultNamespace,
            TypeSerializer<N> namespaceSerializer,
            StateDescriptor<SV> stateDesc)
            throws Exception {
        if (stateRequestHandler == null) {
            throw new FlinkRuntimeException(
                    "setup(StateRequestHandler) must run before any state is created");
        }
        stateDesc.initializeSerializerUnlessSet(executionConfig);
        int stateId = stateIdFor(stateDesc.getStateId());

        return switch (stateDesc.getType()) {
            case VALUE ->
                    (S)
                            new SlateDbValueState<>(
                                    stateRequestHandler,
                                    new SlateDbStateSerde<>(
                                            stateId,
                                            keyEncoder,
                                            keySerializer,
                                            defaultNamespace,
                                            namespaceSerializer),
                                    stateDesc.getSerializer());

            case LIST ->
                    (S)
                            new SlateDbListState<>(
                                    stateRequestHandler,
                                    new SlateDbStateSerde<>(
                                            stateId,
                                            keyEncoder,
                                            keySerializer,
                                            defaultNamespace,
                                            namespaceSerializer),
                                    stateDesc.getSerializer());

            case MAP -> {
                MapStateDescriptor<?, SV> mapDesc = (MapStateDescriptor<?, SV>) stateDesc;
                yield (S)
                        new SlateDbMapState<>(
                                stateRequestHandler,
                                new SlateDbStateSerde<>(
                                        stateId,
                                        keyEncoder,
                                        keySerializer,
                                        defaultNamespace,
                                        namespaceSerializer,
                                        mapDesc.getUserKeySerializer()),
                                mapDesc.getSerializer());
            }

            case REDUCING -> {
                ReducingStateDescriptor<SV> reducingDesc = (ReducingStateDescriptor<SV>) stateDesc;
                yield (S)
                        new SlateDbReducingState<>(
                                stateRequestHandler,
                                new SlateDbStateSerde<>(
                                        stateId, keyEncoder, keySerializer, defaultNamespace, namespaceSerializer),
                                reducingDesc.getReduceFunction(),
                                reducingDesc.getSerializer());
            }

            case AGGREGATING -> {
                AggregatingStateDescriptor<?, SV, ?> aggDesc =
                        (AggregatingStateDescriptor<?, SV, ?>) stateDesc;
                yield (S)
                        new SlateDbAggregatingState<>(
                                stateRequestHandler,
                                new SlateDbStateSerde<>(
                                        stateId, keyEncoder, keySerializer, defaultNamespace, namespaceSerializer),
                                aggDesc.getAggregateFunction(),
                                aggDesc.getSerializer());
            }

            default ->
                    throw new UnsupportedOperationException(
                            stateDesc.getType() + " state is not supported by the SlateDB backend");
        };
    }

    /**
     * Assigns the numeric id that goes into every key this state writes. A restored id always wins,
     * since registration order belongs to the running job and can differ after a restart, which would
     * otherwise point a fresh id at another state's data. A name nobody has seen gets the next id past
     * the highest one restored; restored ids need not be contiguous after a scale-down merge, so a
     * fresh id only has to clear the maximum, not fill any gap.
     */
    private int stateIdFor(String name) {
        Integer existing = stateIdsByName.get(name);
        if (existing != null) {
            return existing;
        }
        int candidate = nextStateId++;
        stateIdsByName.put(name, candidate);
        return candidate;
    }

    @Override
    public StateExecutor createStateExecutor() {
        if (stateExecutor == null) {
            stateExecutor = new SlateDbStateExecutor(resource.getDb(), maxInFlightReads);
        }
        return stateExecutor;
    }

    /**
     * The executor, or null before Flink has asked for one. {@link SlateDbMetrics} reads read-permit
     * and batch counts off it, and registers while the backend is still being built, before
     * {@link #createStateExecutor()} has run; the gauges hold this method, not the object.
     */
    @Nullable
    SlateDbStateExecutor getStateExecutor() {
        return stateExecutor;
    }

    @Override
    public KeyGroupRange getKeyGroupRange() {
        return keyGroupRange;
    }

    /**
     * Takes a checkpoint or a savepoint. Nothing is copied: a flush turns the memtable into SSTs, and
     * a detached SlateDB checkpoint pins the manifest naming them, and that pointer is what Flink
     * stores.
     *
     * <p>{@code isSavepoint} used to be ignored (DESIGN-GAP-PLAN.md Phase 2): every snapshot pinned the
     * same way and entered {@link #pendingCheckpoints}, so a savepoint's pin looked to
     * {@link #notifyCheckpointComplete} like an ordinary checkpoint a later one had subsumed, and was
     * deleted the moment any later checkpoint completed regardless of whether the savepoint was ever
     * restored from. A savepoint now pins with an unbounded lifetime under a different name
     * ({@link SlateDbResource#checkpoint}) and never enters {@link #pendingCheckpoints}, so nothing
     * completing, aborting, or subsuming a later checkpoint ever reaches it; something has to dispose
     * it explicitly later (§15.7 phase 9 / DESIGN-GAP-PLAN.md Phase 6).
     *
     * <p>The returned future is already complete: the flush is the only slow part, it has to happen
     * while the operator is stopped anyway, and Flink expects a {@code RunnableFuture} it may run on
     * the async checkpoint thread regardless.
     */
    @Override
    public RunnableFuture<SnapshotResult<KeyedStateHandle>> snapshot(
            long checkpointId,
            long timestamp,
            CheckpointStreamFactory streamFactory,
            CheckpointOptions checkpointOptions)
            throws Exception {
        boolean isSavepoint = checkpointOptions.getCheckpointType().isSavepoint();
        SlateDbCheckpointPointer pointer =
                resource.checkpoint(checkpointId, stateIdsByName, isSavepoint);
        if (!isSavepoint) {
            pendingCheckpoints.put(checkpointId, pointer.slateCheckpointId());
        }

        KeyedStateHandle handle = pointer.toKeyedStateHandle();
        CompletableFuture<SnapshotResult<KeyedStateHandle>> future =
                CompletableFuture.completedFuture(SnapshotResult.of(handle));
        return new CompletedRunnableFuture<>(future);
    }

    /**
     * Only {@code checkpointId} moves to {@link #completedCheckpoints}. Flink's contract lets an older
     * checkpoint still in {@link #pendingCheckpoints} have failed, so it takes no retention slot. What
     * falls outside the newest {@link #numRetainedCheckpoints} completed gets unpinned, and so does
     * every pending pin older than all of them (DESIGN-GAP-PLAN.md Phase 2).
     */
    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        String slateId = pendingCheckpoints.remove(checkpointId);
        if (slateId != null) {
            completedCheckpoints.put(checkpointId, slateId);
        }

        while (completedCheckpoints.size() > numRetainedCheckpoints) {
            Map.Entry<Long, String> oldest = completedCheckpoints.pollFirstEntry();
            resource.deleteCheckpoint(oldest.getValue());
        }
        if (completedCheckpoints.size() == numRetainedCheckpoints) {
            NavigableMap<Long, String> olderThanEveryRetained =
                    pendingCheckpoints.headMap(completedCheckpoints.firstKey(), false);
            olderThanEveryRetained.values().forEach(resource::deleteCheckpoint);
            olderThanEveryRetained.clear();
        }

        // Pushes the expiry of what's still pinned forward, on a finite checkpoint.lifetime (a no-op on
        // the unbounded default, and rate-limited inside the resource either way). Runs here, not in
        // snapshot(), because this callback is what says a checkpoint is retained, which is what makes
        // its lifetime matter.
        resource.refreshCheckpoints();
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) {
        removeAndDeletePin(checkpointId);
    }

    @Override
    public void notifyCheckpointSubsumed(long checkpointId) {
        removeAndDeletePin(checkpointId);
    }

    /**
     * Finds {@code checkpointId} in whichever of {@link #pendingCheckpoints}/{@link #completedCheckpoints}
     * still holds it and deletes its pin. Checked in both, since Flink's retained-checkpoint accounting
     * and this backend's own "outside {@link #numRetainedCheckpoints}" eviction should normally agree on
     * timing but aren't guaranteed to: an id already moved to {@link #completedCheckpoints} still needs
     * finding here if Flink subsumes or aborts it first.
     */
    private void removeAndDeletePin(long checkpointId) {
        String slateId = pendingCheckpoints.remove(checkpointId);
        if (slateId == null) {
            slateId = completedCheckpoints.remove(checkpointId);
        }
        if (slateId != null) {
            resource.deleteCheckpoint(slateId);
        }
    }

    @Override
    public <T extends HeapPriorityQueueElement & PriorityComparable<? super T> & Keyed<?>>
            KeyGroupedInternalPriorityQueue<T> create(
                    String stateName, TypeSerializer<T> byteOrderedElementSerializer) {
        KeyGroupedInternalPriorityQueue<T> queue =
                priorityQueueFactory.create(stateName, byteOrderedElementSerializer);
        bulkAddStashedTimers(stateName, queue);
        return queue;
    }

    @Override
    public <T extends HeapPriorityQueueElement & PriorityComparable<? super T> & Keyed<?>>
            KeyGroupedInternalPriorityQueue<T> create(
                    String stateName,
                    TypeSerializer<T> byteOrderedElementSerializer,
                    boolean allowFutureMetadataUpdates) {
        KeyGroupedInternalPriorityQueue<T> queue =
                priorityQueueFactory.create(
                        stateName, byteOrderedElementSerializer, allowFutureMetadataUpdates);
        bulkAddStashedTimers(stateName, queue);
        return queue;
    }

    /**
     * Adds a canonical import's decoded timer elements into {@code stateName}'s just-created heap
     * queue, once: {@link Map#remove} means a second {@code create()} call for the same name (either
     * overload) never re-adds them. A no-op outside a canonical restore, since {@link #timerStash} is
     * then empty.
     */
    @SuppressWarnings("unchecked")
    private <T> void bulkAddStashedTimers(String stateName, KeyGroupedInternalPriorityQueue<T> queue) {
        List<Object> stashed = timerStash.remove(stateName);
        if (stashed == null) {
            return;
        }
        for (Object element : stashed) {
            queue.add((T) element);
        }
    }

    /**
     * True: heap timers are snapshotted by the operator's own synchronous path. False would leave
     * timers out of the checkpoint entirely.
     */
    @Override
    public boolean requiresLegacySynchronousTimerSnapshots(
            org.apache.flink.runtime.checkpoint.SnapshotType checkpointType) {
        return true;
    }

    /**
     * False: a state object carries thread-local serializer buffers and a state id. Safe to reuse
     * across key-context switches, but the framework may hand it to another operator, which would
     * silently mix state ids.
     */
    @Override
    public boolean isSafeToReuseKVState() {
        return false;
    }

    @Override
    public String getBackendTypeIdentifier() {
        return SlateDbStateBackend.IDENTIFIER;
    }

    @Override
    public synchronized void dispose() {
        if (disposed) {
            return;
        }
        disposed = true;
        if (stateExecutor != null) {
            stateExecutor.shutdown();
        }
        statesByName.clear();
        IOUtils.closeQuietly(resource);
        LOG.info("Disposed SlateDB keyed state backend for {}", resource.getDbPath());
    }

    @Override
    public void close() throws IOException {
        dispose();
    }

    /** A {@code RunnableFuture} that is already done. Running it is a no-op. */
    private static final class CompletedRunnableFuture<T> implements RunnableFuture<T> {

        private final CompletableFuture<T> delegate;

        CompletedRunnableFuture(CompletableFuture<T> delegate) {
            this.delegate = delegate;
        }

        @Override
        public void run() {}

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return false;
        }

        @Override
        public boolean isCancelled() {
            return false;
        }

        @Override
        public boolean isDone() {
            return delegate.isDone();
        }

        @Override
        public T get() throws InterruptedException, ExecutionException {
            return delegate.get();
        }

        @Override
        public T get(long timeout, TimeUnit unit)
                throws InterruptedException, ExecutionException, TimeoutException {
            return delegate.get(timeout, unit);
        }
    }
}
