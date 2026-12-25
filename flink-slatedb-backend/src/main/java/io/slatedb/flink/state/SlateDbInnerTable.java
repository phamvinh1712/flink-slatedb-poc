package io.slatedb.flink.state;

import org.apache.flink.runtime.asyncprocessing.StateRequest;

import java.io.IOException;

/**
 * What the executor needs from a state object in order to serve a request without knowing which kind
 * of state it is. Same role as ForSt's {@code ForStInnerTable}: the state class owns serialization, the
 * executor owns batching and I/O.
 *
 * @param <V> the state value type
 */
interface SlateDbInnerTable<V> {

    /** The SlateDB key for this request's (key, namespace), including the key-group prefix. */
    byte[] serializeKey(StateRequest<?, ?, ?, ?> request) throws IOException;

    byte[] serializeValue(V value) throws IOException;

    V deserializeValue(byte[] valueBytes) throws IOException;

    /** Numeric id of this state, the second component of every key this table writes. */
    int getStateId();
}
