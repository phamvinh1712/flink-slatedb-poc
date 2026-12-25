package io.slatedb.flink.state;

import org.apache.flink.api.common.state.v2.ListState;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.asyncprocessing.StateRequest;
import org.apache.flink.runtime.asyncprocessing.StateRequestHandler;
import org.apache.flink.runtime.state.ListDelimitedSerializer;
import org.apache.flink.runtime.state.v2.AbstractListState;

import java.io.IOException;
import java.util.List;

/**
 * {@code ListState} over SlateDB, one blob per (key, namespace) in Flink's own canonical savepoint
 * format ({@link ListDelimitedSerializer}: element bytes joined by a single {@code ','} delimiter, no
 * length prefixes, no whole-list envelope - MIGRATION-PLAN.md Phase 1). {@code LIST_ADD}/
 * {@code LIST_ADD_ALL} exploit that lack of envelope to splice new elements onto the existing blob
 * ({@link #appendSerialized}) instead of decoding the whole list, appending, and re-encoding it.
 *
 * <p>Breaking change from the previous count-prefixed format ({@code [count:int][len:int][bytes]...}):
 * list state written by an older build of this backend cannot be read by this one, and vice versa.
 * README §15.7 and MIGRATION-PLAN.md cover the migration path.
 *
 * @param <K> key type
 * @param <N> namespace type
 * @param <V> element type
 */
class SlateDbListState<K, N, V> extends AbstractListState<K, N, V>
        implements ListState<V>, SlateDbListTable<V> {

    /** Matches {@link ListDelimitedSerializer}'s own private delimiter constant exactly (verified against
     * its source, flink-runtime 2.3.0: {@code private static final byte DELIMITER = ',';}) - needed here
     * because that class exposes no public append operation, only serialize-the-whole-list. */
    private static final byte DELIMITER = ',';

    private final SlateDbStateSerde<K, N> serde;

    SlateDbListState(
            StateRequestHandler stateRequestHandler,
            SlateDbStateSerde<K, N> serde,
            TypeSerializer<V> elementSerializer) {
        super(stateRequestHandler, elementSerializer);
        this.serde = serde;
    }

    @Override
    public int getStateId() {
        return serde.getStateId();
    }

    @Override
    public byte[] serializeKey(StateRequest<?, ?, ?, ?> request) throws IOException {
        return serde.serializeKey(request);
    }

    @Override
    public byte[] serializeValue(List<V> list) throws IOException {
        // A fresh instance per call: ListDelimitedSerializer keeps its scratch buffers as mutable
        // instance fields, so sharing one across concurrent executor threads would race on them.
        return new ListDelimitedSerializer().serializeList(list, getValueSerializer());
    }

    @Override
    public List<V> deserializeValue(byte[] valueBytes) throws IOException {
        return new ListDelimitedSerializer().deserializeList(valueBytes, getValueSerializer());
    }

    @Override
    public byte[] appendSerialized(byte[] current, List<V> newElements) throws IOException {
        if (newElements.isEmpty()) {
            return current == null ? new byte[0] : current;
        }
        byte[] appended = new ListDelimitedSerializer().serializeList(newElements, getValueSerializer());
        if (current == null || current.length == 0) {
            return appended;
        }
        byte[] out = new byte[current.length + 1 + appended.length];
        System.arraycopy(current, 0, out, 0, current.length);
        out[current.length] = DELIMITER;
        System.arraycopy(appended, 0, out, current.length + 1, appended.length);
        return out;
    }
}
