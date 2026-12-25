package io.slatedb.flink.state;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.state.v2.AggregatingState;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.asyncprocessing.StateRequest;
import org.apache.flink.runtime.asyncprocessing.StateRequestHandler;
import org.apache.flink.runtime.state.v2.AbstractAggregatingState;

import java.io.IOException;

/**
 * {@code AggregatingState} over SlateDB. What is stored is the accumulator, not the aggregate result;
 * {@code AbstractAggregatingState.asyncGet} applies {@code getResult} after the read.
 *
 * <p>Like {@link SlateDbReducingState}, the fold happens in Flink's code. {@code asyncAdd} reads the
 * accumulator, calls {@code AggregateFunction.add}, and sends {@code AGGREGATING_ADD} with the new
 * accumulator, so the backend does a get and a put. A null payload erases.
 *
 * @param <K> key type
 * @param <N> namespace type
 * @param <IN> input type
 * @param <ACC> accumulator type, which is what is written to SlateDB
 * @param <OUT> result type
 */
class SlateDbAggregatingState<K, N, IN, ACC, OUT> extends AbstractAggregatingState<K, N, IN, ACC, OUT>
        implements AggregatingState<IN, OUT>, SlateDbInnerTable<ACC> {

    private final SlateDbStateSerde<K, N> serde;

    SlateDbAggregatingState(
            StateRequestHandler stateRequestHandler,
            SlateDbStateSerde<K, N> serde,
            AggregateFunction<IN, ACC, OUT> aggregateFunction,
            TypeSerializer<ACC> accumulatorSerializer) {
        super(stateRequestHandler, aggregateFunction, accumulatorSerializer);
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
    public byte[] serializeValue(ACC accumulator) throws IOException {
        return serde.serialize(getValueSerializer(), accumulator);
    }

    @Override
    public ACC deserializeValue(byte[] valueBytes) throws IOException {
        return serde.deserialize(getValueSerializer(), valueBytes);
    }
}
