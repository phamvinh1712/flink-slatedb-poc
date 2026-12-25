package io.slatedb.flink.state;

import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.asyncprocessing.StateRequest;
import org.apache.flink.runtime.asyncprocessing.StateRequestHandler;
import org.apache.flink.runtime.state.v2.AbstractValueState;

import java.io.IOException;

/**
 * {@code ValueState} over SlateDB.
 *
 * <p>Flink supplies {@link AbstractValueState}, which turns {@code asyncValue()} / {@code asyncUpdate()}
 * into {@code VALUE_GET} / {@code VALUE_UPDATE} requests and hands them to the request handler. So this
 * class holds no logic beyond serialization; the interesting part is in {@link SlateDbStateExecutor}.
 *
 * @param <K> key type
 * @param <N> namespace type
 * @param <V> value type
 */
class SlateDbValueState<K, N, V> extends AbstractValueState<K, N, V>
        implements ValueState<V>, SlateDbInnerTable<V> {

    private final SlateDbStateSerde<K, N> serde;

    SlateDbValueState(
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

    @Override
    public byte[] serializeKey(StateRequest<?, ?, ?, ?> request) throws IOException {
        return serde.serializeKey(request);
    }

    @Override
    public byte[] serializeValue(V value) throws IOException {
        return serde.serialize(getValueSerializer(), value);
    }

    @Override
    public V deserializeValue(byte[] valueBytes) throws IOException {
        return serde.deserialize(getValueSerializer(), valueBytes);
    }
}
