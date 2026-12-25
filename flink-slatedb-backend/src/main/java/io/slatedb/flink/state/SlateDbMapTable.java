package io.slatedb.flink.state;

import org.apache.flink.runtime.asyncprocessing.StateRequest;
import org.apache.flink.runtime.asyncprocessing.StateRequestHandler;

import java.io.IOException;

/**
 * The extra things the executor needs from a map state, on top of {@link SlateDbInnerTable}: a map
 * state occupies a range of SlateDB keys rather than one, so the executor must build the common prefix
 * (key group, state id, key, namespace) itself, append a user key to it, and read a user key back out
 * of a raw key from a scan.
 *
 * @param <UK> map user-key type
 * @param <V> map value type
 */
interface SlateDbMapTable<UK, V> extends SlateDbInnerTable<V> {

    /** Everything up to but not including the user key. This is what scans seek on. */
    byte[] serializePrefix(StateRequest<?, ?, ?, ?> request) throws IOException;

    /** The prefix with {@code userKey} appended. */
    byte[] serializeKeyWithUserKey(StateRequest<?, ?, ?, ?> request, UK userKey) throws IOException;

    /** Reads the user key back out of a raw SlateDB key; {@code offset} is the prefix length, which the
     * caller already knows since it built the prefix to scan with. */
    UK deserializeUserKey(byte[] rawKey, int offset) throws IOException;

    /**
     * The handler a partially loaded iterator sends its continuation request to; inherited from
     * {@code AbstractKeyedState}, declared here so the executor can reach it without knowing the
     * concrete state class.
     */
    StateRequestHandler getStateRequestHandler();
}
