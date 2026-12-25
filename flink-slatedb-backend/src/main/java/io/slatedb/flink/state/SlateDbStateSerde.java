package io.slatedb.flink.state;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.asyncprocessing.RecordContext;
import org.apache.flink.runtime.asyncprocessing.StateRequest;

import javax.annotation.Nullable;

import java.io.IOException;

/**
 * The key-encoding plumbing every SlateDb state class needs, in one place instead of five copies. One
 * instance per state object: the executor runs requests on a thread pool, and a
 * {@code DataOutputSerializer} is a mutable buffer, so a state's serializer views and buffers are
 * {@link ThreadLocal}, each duplicated from the descriptor's serializer rather than shared. The
 * user-key serializer and its read buffer are map-only; every other kind uses the shorter constructor,
 * and {@link #deserializeUserKey} throws for those.
 *
 * @param <K> key type
 * @param <N> namespace type
 */
final class SlateDbStateSerde<K, N> {

    private final int stateId;
    private final SlateDbKeyEncoder keyEncoder;
    private final TypeSerializer<K> keySerializer;
    private final N defaultNamespace;
    private final ThreadLocal<TypeSerializer<N>> namespaceSerializer;
    private final ThreadLocal<DataOutputSerializer> keyOut;
    private final ThreadLocal<DataOutputSerializer> valueOut;
    private final ThreadLocal<DataInputDeserializer> valueIn;

    @Nullable private final ThreadLocal<TypeSerializer<Object>> userKeySerializer;
    @Nullable private final ThreadLocal<DataInputDeserializer> keyIn;

    SlateDbStateSerde(
            int stateId,
            SlateDbKeyEncoder keyEncoder,
            TypeSerializer<K> keySerializer,
            N defaultNamespace,
            TypeSerializer<N> namespaceSerializer) {
        this(stateId, keyEncoder, keySerializer, defaultNamespace, namespaceSerializer, null);
    }

    @SuppressWarnings("unchecked")
    <UK> SlateDbStateSerde(
            int stateId,
            SlateDbKeyEncoder keyEncoder,
            TypeSerializer<K> keySerializer,
            N defaultNamespace,
            TypeSerializer<N> namespaceSerializer,
            TypeSerializer<UK> userKeySerializer) {
        this.stateId = stateId;
        this.keyEncoder = keyEncoder;
        this.keySerializer = keySerializer;
        this.defaultNamespace = defaultNamespace;
        this.namespaceSerializer = ThreadLocal.withInitial(namespaceSerializer::duplicate);
        this.keyOut = ThreadLocal.withInitial(() -> new DataOutputSerializer(64));
        this.valueOut = ThreadLocal.withInitial(() -> new DataOutputSerializer(64));
        this.valueIn = ThreadLocal.withInitial(DataInputDeserializer::new);
        if (userKeySerializer == null) {
            this.userKeySerializer = null;
            this.keyIn = null;
        } else {
            this.userKeySerializer =
                    ThreadLocal.withInitial(() -> (TypeSerializer<Object>) userKeySerializer.duplicate());
            this.keyIn = ThreadLocal.withInitial(DataInputDeserializer::new);
        }
    }

    int getStateId() {
        return stateId;
    }

    /** The key for a request that names no single entry: key group, state id, key, namespace. */
    @SuppressWarnings("unchecked")
    byte[] serializeKey(StateRequest<?, ?, ?, ?> request) throws IOException {
        RecordContext<K> ctx = (RecordContext<K>) request.getRecordContext();
        N namespace =
                keyEncoder.resolveNamespace(request, stateId, defaultNamespace, namespaceSerializer.get());
        return keyEncoder.encode(
                keyOut.get(),
                ctx.getKeyGroup(),
                stateId,
                ctx.getKey(),
                keySerializer,
                namespace,
                namespaceSerializer.get());
    }

    /** Same encoding as {@link #serializeKey}; a distinct name for map's own prefix-scan call sites. */
    byte[] serializePrefix(StateRequest<?, ?, ?, ?> request) throws IOException {
        return serializeKey(request);
    }

    /** Same, plus a map user key appended. */
    @SuppressWarnings("unchecked")
    <UK> byte[] serializeKeyWithUserKey(StateRequest<?, ?, ?, ?> request, UK userKey) throws IOException {
        RecordContext<K> ctx = (RecordContext<K>) request.getRecordContext();
        N namespace =
                keyEncoder.resolveNamespace(request, stateId, defaultNamespace, namespaceSerializer.get());
        return keyEncoder.encodeWithUserKey(
                keyOut.get(),
                ctx.getKeyGroup(),
                stateId,
                ctx.getKey(),
                keySerializer,
                namespace,
                namespaceSerializer.get(),
                userKey,
                (TypeSerializer<UK>) (TypeSerializer<?>) userKeySerializer.get());
    }

    @SuppressWarnings("unchecked")
    <UK> UK deserializeUserKey(byte[] rawKey, int offset) throws IOException {
        if (userKeySerializer == null) {
            throw new IllegalStateException(
                    "state=" + stateId + " has no user-key serializer; deserializeUserKey is map-only");
        }
        DataInputDeserializer in = keyIn.get();
        in.setBuffer(rawKey, offset, rawKey.length - offset);
        return (UK) userKeySerializer.get().deserialize(in);
    }

    /** The value buffer, for a value codec more involved than one {@link #serialize} call (list, map). */
    DataOutputSerializer valueOut() {
        DataOutputSerializer out = valueOut.get();
        out.clear();
        return out;
    }

    /** The value read buffer, for a value codec more involved than one {@link #deserialize} call. */
    DataInputDeserializer valueIn(byte[] valueBytes) {
        DataInputDeserializer in = valueIn.get();
        in.setBuffer(valueBytes);
        return in;
    }

    /** Serializes one value with no extra framing: value, reducing, and aggregating state's whole codec. */
    <V> byte[] serialize(TypeSerializer<V> serializer, V value) throws IOException {
        DataOutputSerializer out = valueOut();
        serializer.serialize(value, out);
        return out.getCopyOfBuffer();
    }

    <V> V deserialize(TypeSerializer<V> serializer, byte[] valueBytes) throws IOException {
        return serializer.deserialize(valueIn(valueBytes));
    }
}
