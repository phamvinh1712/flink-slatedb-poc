package io.slatedb.flink.state;

import org.apache.flink.api.common.functions.ReduceFunction;
import org.apache.flink.api.common.state.v2.ReducingState;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.asyncprocessing.StateRequest;
import org.apache.flink.runtime.asyncprocessing.StateRequestHandler;
import org.apache.flink.runtime.state.v2.AbstractReducingState;

import java.io.IOException;

/**
 * {@code ReducingState} over SlateDB: one value per (key, namespace), same layout as
 * {@link SlateDbValueState}. The reduce never happens here: {@code AbstractReducingState.asyncAdd}
 * reads the current value, applies the {@link ReduceFunction} in Flink's own code, and sends the
 * result as a {@code REDUCING_ADD}, so the backend sees a get and a put and the executor treats it as
 * a plain put. A null payload means erase, which is how {@code mergeNamespaces} empties a source
 * namespace after folding it into the target.
 *
 * @param <K> key type
 * @param <N> namespace type
 * @param <V> value type
 */
class SlateDbReducingState<K, N, V> extends AbstractReducingState<K, N, V>
        implements ReducingState<V>, SlateDbInnerTable<V> {

    private final SlateDbStateSerde<K, N> serde;

    SlateDbReducingState(
            StateRequestHandler stateRequestHandler,
            SlateDbStateSerde<K, N> serde,
            ReduceFunction<V> reduceFunction,
            TypeSerializer<V> valueSerializer) {
        super(stateRequestHandler, reduceFunction, valueSerializer);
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
