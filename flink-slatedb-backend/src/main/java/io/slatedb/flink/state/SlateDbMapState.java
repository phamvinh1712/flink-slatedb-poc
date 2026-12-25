package io.slatedb.flink.state;

import org.apache.flink.api.common.state.v2.MapState;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.asyncprocessing.StateRequest;
import org.apache.flink.runtime.asyncprocessing.StateRequestHandler;
import org.apache.flink.runtime.state.v2.AbstractMapState;

import java.io.IOException;

/**
 * {@code MapState} over SlateDB, one SlateDB key per map entry: the user key sits on the end of the
 * composite key, so every entry of one (key, namespace) shares a prefix and a scan over it is the whole
 * map, making {@code entries()}/{@code keys()}/{@code values()}/{@code isEmpty()}/{@code clear()} range
 * operations instead of one big blob read (unlike {@link SlateDbListState}, so a map entry read touches
 * one key while a list element read pulls the whole list). Values carry a one-byte null flag, since
 * {@code put(k, null)} is legal and {@code contains(k)} must still answer true for it; both the
 * single-put and put-all paths write the flag so the encodings agree, unlike ForSt, which writes it on
 * only one path.
 *
 * @param <K> key type
 * @param <N> namespace type
 * @param <UK> map user-key type
 * @param <V> map value type
 */
class SlateDbMapState<K, N, UK, V> extends AbstractMapState<K, N, UK, V>
        implements MapState<UK, V>, SlateDbMapTable<UK, V> {

    private final SlateDbStateSerde<K, N> serde;

    SlateDbMapState(
            StateRequestHandler stateRequestHandler,
            SlateDbStateSerde<K, N> serde,
            TypeSerializer<V> valueSerializer) {
        super(stateRequestHandler, valueSerializer);
        this.serde = serde;
    }

    @Override
    public int getStateId() {
        return serde.getStateId();
    }

    @SuppressWarnings("unchecked")
    @Override
    public byte[] serializeKey(StateRequest<?, ?, ?, ?> request) throws IOException {
        return switch (request.getRequestType()) {
            case MAP_GET, MAP_CONTAINS, MAP_REMOVE ->
                    serializeKeyWithUserKey(request, (UK) request.getPayload());

            case MAP_PUT -> {
                Tuple2<UK, V> entry = (Tuple2<UK, V>) request.getPayload();
                yield serializeKeyWithUserKey(request, entry.f0);
            }

            default -> serializePrefix(request);
        };
    }

    @Override
    public byte[] serializePrefix(StateRequest<?, ?, ?, ?> request) throws IOException {
        return serde.serializePrefix(request);
    }

    @Override
    public byte[] serializeKeyWithUserKey(StateRequest<?, ?, ?, ?> request, UK userKey)
            throws IOException {
        return serde.serializeKeyWithUserKey(request, userKey);
    }

    @Override
    public UK deserializeUserKey(byte[] rawKey, int offset) throws IOException {
        return serde.deserializeUserKey(rawKey, offset);
    }

    @Override
    public byte[] serializeValue(V value) throws IOException {
        DataOutputSerializer out = serde.valueOut();
        out.writeBoolean(value == null);
        if (value != null) {
            getValueSerializer().serialize(value, out);
        }
        return out.getCopyOfBuffer();
    }

    @Override
    public V deserializeValue(byte[] valueBytes) throws IOException {
        DataInputDeserializer in = serde.valueIn(valueBytes);
        if (in.readBoolean()) {
            return null;
        }
        return getValueSerializer().deserialize(in);
    }
}
