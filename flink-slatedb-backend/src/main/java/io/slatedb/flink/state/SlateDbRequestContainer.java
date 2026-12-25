package io.slatedb.flink.state;

import org.apache.flink.runtime.asyncprocessing.AsyncRequestContainer;
import org.apache.flink.runtime.asyncprocessing.StateRequest;
import org.apache.flink.runtime.asyncprocessing.StateRequestType;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Sorts a batch of state requests into reads and writes, so the executor can pipeline the reads and
 * coalesce the writes into one {@code WriteBatch}. Same job as ForSt's {@code ForStStateRequestClassifier}.
 *
 * <p>Ordering inside the batch is the subtle part. Flink's {@code KeyAccountingUnit} holds a key
 * for one record's whole lifetime, so two different records never race on the same key. Two unchained
 * calls inside one record's own processing are not protected this way: neither waits for the other's
 * future, so the same key can land twice in one container. Window operators do this when they flush
 * buffered rows per (key, window) (DESIGN-GAP-PLAN.md Phase 1). See
 * {@link SlateDbStateExecutor#splitIntoWaves} for the fix: same-key requests split across separate
 * waves instead of sharing one read-then-write-then-iterate pass, so a write earlier in arrival order
 * is visible to a read later in it, and two read-modify-writes to the same key never both start from
 * the same base value.
 *
 * <p>{@code REDUCING_ADD} and {@code AGGREGATING_ADD} are one case {@code splitIntoWaves} cannot fix
 * this way: Flink folds them before they ever arrive here, so two racing upstream still land wrong
 * regardless of wave splitting (COVERAGE-FOLLOWUP-PLAN.md Phase 1).
 */
class SlateDbRequestContainer implements AsyncRequestContainer<StateRequest<?, ?, ?, ?>> {

    /**
     * {@code -Dslatedb.trace.state-requests=true}: {@link SlateDbStateExecutor} logs one line per
     * request at each point it serializes a key (WINDOW-AGG-FIX-PLAN.md step 2). A plain boolean check,
     * so nothing here allocates when it's off.
     */
    static final boolean TRACE = Boolean.getBoolean("slatedb.trace.state-requests");

    private static final AtomicInteger CONTAINER_SEQ = new AtomicInteger();

    /** This container's id in the trace log. 0, and never read, when {@link #TRACE} is off. */
    final int containerId = TRACE ? CONTAINER_SEQ.incrementAndGet() : 0;

    /** Request to its position in {@link #arrivalOrder}, stamped by {@link #offer}. Null, and never
     * written to, when {@link #TRACE} is off. */
    private final Map<StateRequest<?, ?, ?, ?>, Integer> traceSeq = TRACE ? new IdentityHashMap<>() : null;

    final List<StateRequest<?, ?, ?, ?>> reads = new ArrayList<>();
    final List<StateRequest<?, ?, ?, ?>> writes = new ArrayList<>();
    final List<StateRequest<?, ?, ?, ?>> iterations = new ArrayList<>();

    /** Every request, in the order {@link #offer} saw it: the order {@link #reads}/{@link #writes}/
     * {@link #iterations} individually don't preserve, and waves are cut from. */
    final List<StateRequest<?, ?, ?, ?>> arrivalOrder = new ArrayList<>();

    /**
     * What the read phase found on behalf of a write: a read-modify-write ({@code LIST_ADD}) leaves the
     * current value bytes here, a map {@code clear()} leaves the keys its scan found. The write phase
     * takes them back out. Identity comparison, since two {@code StateRequest}s are the same request
     * only as the same object; the class inherits {@code Object.equals}.
     */
    final Map<StateRequest<?, ?, ?, ?>, Object> resolved = new IdentityHashMap<>();

    @Override
    public void offer(StateRequest<?, ?, ?, ?> request) {
        if (TRACE) {
            traceSeq.put(request, arrivalOrder.size());
        }
        arrivalOrder.add(request);
        switch (request.getRequestType()) {
            case VALUE_GET,
                    LIST_GET,
                    MAP_GET,
                    MAP_CONTAINS,
                    MAP_IS_EMPTY,
                    REDUCING_GET,
                    AGGREGATING_GET ->
                    reads.add(request);

            case VALUE_UPDATE,
                    LIST_ADD,
                    LIST_UPDATE,
                    LIST_ADD_ALL,
                    MAP_PUT,
                    MAP_PUT_ALL,
                    MAP_REMOVE,
                    REDUCING_ADD,
                    AGGREGATING_ADD,
                    CLEAR ->
                    writes.add(request);

            case MAP_ITER, MAP_ITER_KEY, MAP_ITER_VALUE, ITERATOR_LOADING -> iterations.add(request);

            case SYNC_POINT ->
                    // Owned by the async controller, never handed to a StateExecutor.
                    throw new IllegalStateException("SYNC_POINT should not reach the state executor");

            case CUSTOMIZED ->
                    throw new UnsupportedOperationException(
                            "Unsupported state request type: " + request.getRequestType());

            default ->
                    throw new UnsupportedOperationException(
                            "Unsupported state request type: " + request.getRequestType());
        }
    }

    @Override
    public boolean isEmpty() {
        return reads.isEmpty() && writes.isEmpty() && iterations.isEmpty();
    }

    int size() {
        return reads.size() + writes.size() + iterations.size();
    }

    /**
     * True for the request types that read before they write: only the list appends, since a list is
     * one blob and appending means fetching it, adding to it, and putting it back.
     *
     * <p>{@code REDUCING_ADD} and {@code AGGREGATING_ADD} look like read-modify-write and aren't:
     * {@code AbstractReducingState.asyncAdd} reads the current value with its own {@code REDUCING_GET},
     * applies the {@code ReduceFunction}, and only then sends {@code REDUCING_ADD} with the folded
     * result ({@code AbstractAggregatingState} does the same with {@code AggregateFunction.add}). By
     * the time either reaches the executor it's a plain put.
     */
    static boolean needsReadBeforeWrite(StateRequestType type) {
        return type == StateRequestType.LIST_ADD || type == StateRequestType.LIST_ADD_ALL;
    }

    /** This request's position among everything {@link #offer}ed here, or -1 when {@link #TRACE} is off. */
    int traceSeqOf(StateRequest<?, ?, ?, ?> request) {
        if (!TRACE) {
            return -1;
        }
        Integer seq = traceSeq.get(request);
        return seq == null ? -1 : seq;
    }
}
