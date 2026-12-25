package io.slatedb.flink.state;

import org.apache.flink.api.common.state.v2.State;
import org.apache.flink.runtime.asyncprocessing.AbstractStateIterator;
import org.apache.flink.runtime.asyncprocessing.StateRequestHandler;
import org.apache.flink.runtime.asyncprocessing.StateRequestType;

import io.slatedb.uniffi.DbIterator;

import javax.annotation.Nullable;

import java.util.Collection;

/**
 * A partially loaded map iterator: some entries in hand, and a live {@link DbIterator} to get the
 * rest. Must extend {@link AbstractStateIterator}, not implement {@code StateIterator} directly, since
 * Flink's {@code SyncIteratorWrapper} drains only what tests {@code instanceof AbstractStateIterator}
 * and calls {@code onNextSync}, leaving anything else to read as silently empty under sync
 * {@code keys()}/{@code values()}/{@code iterator()}; the continuation payload carries the open
 * {@code DbIterator} back to the executor to resume the scan, the same way ForSt carries a
 * {@code RocksIterator}, and a caller that stops early leaves it open until SlateDB's cleaner frees it
 * at a time nobody controls (ForSt has the same hole).
 *
 * @param <T> what the caller iterates: a map entry, a user key, or a value
 */
class SlateDbMapIterator<T> extends AbstractStateIterator<T> {

    /** What the executor needs to pick a scan back up where the last page left off. */
    static final class Continuation {

        /** The type that started the iteration: {@code MAP_ITER}, {@code _KEY} or {@code _VALUE}. */
        final StateRequestType originalRequestType;

        final DbIterator dbIterator;

        /**
         * Where the user key starts in a raw SlateDB key, carried rather than recomputed: rebuilding it
         * means re-serializing the prefix, and the continuation request's namespace is whatever the
         * state's current namespace happens to be by then, not necessarily the one the scan started on.
         */
        final int userKeyOffset;

        Continuation(
                StateRequestType originalRequestType, DbIterator dbIterator, int userKeyOffset) {
            this.originalRequestType = originalRequestType;
            this.dbIterator = dbIterator;
            this.userKeyOffset = userKeyOffset;
        }
    }

    private final StateRequestType originalRequestType;

    private final boolean encounterEnd;

    /** Null once the scan has run out; otherwise the iterator the next load continues from. */
    @Nullable private final DbIterator dbIterator;

    private final int userKeyOffset;

    SlateDbMapIterator(
            State originalState,
            StateRequestType originalRequestType,
            StateRequestHandler stateHandler,
            Collection<T> partialResult,
            boolean encounterEnd,
            @Nullable DbIterator dbIterator,
            int userKeyOffset) {
        super(originalState, StateRequestType.ITERATOR_LOADING, stateHandler, partialResult);
        this.originalRequestType = originalRequestType;
        this.encounterEnd = encounterEnd;
        this.dbIterator = dbIterator;
        this.userKeyOffset = userKeyOffset;
    }

    @Override
    public boolean hasNextLoading() {
        return !encounterEnd;
    }

    @Override
    protected Object nextPayloadForContinuousLoading() {
        return new Continuation(originalRequestType, dbIterator, userKeyOffset);
    }
}
