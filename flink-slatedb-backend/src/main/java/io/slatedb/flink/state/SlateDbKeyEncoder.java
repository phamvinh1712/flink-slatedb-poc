package io.slatedb.flink.state;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.asyncprocessing.StateRequest;
import org.apache.flink.runtime.state.CompositeKeySerializationUtils;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;

import java.io.IOException;

/**
 * Turns (key group, state id, key, namespace) into one SlateDB key: SlateDB has a single keyspace, so
 * the column families a RocksDB-shaped backend would use become a prefix.
 *
 * <p>Layout: {@code [keyGroup 1-2B big-endian][stateId 2B][key][namespace][userKey?]}. Big-endian
 * keeps a key-group range contiguous, so a rescale clone clips it with {@code withProjectionRange}
 * instead of scanning. State id sits after the key group so one group's data stays contiguous across
 * states. Widths follow {@code computeRequiredBytesInKeyGroupPrefix}, matching Flink's own backends.
 */
final class SlateDbKeyEncoder {

    /** Bytes of key-group prefix, 1 or 2. */
    private final int keyGroupPrefixBytes;

    SlateDbKeyEncoder(int numberOfKeyGroups) {
        this.keyGroupPrefixBytes =
                CompositeKeySerializationUtils.computeRequiredBytesInKeyGroupPrefix(
                        numberOfKeyGroups);
    }

    int getKeyGroupPrefixBytes() {
        return keyGroupPrefixBytes;
    }

    /** Total prefix width: key group plus the 2-byte state id. */
    int getPrefixBytes() {
        return keyGroupPrefixBytes + 2;
    }

    /** Writes the key-group and state-id prefix; everything else in a SlateDB key follows it, and every
     * scan bound starts with it. */
    void writePrefix(DataOutputSerializer out, int keyGroup, int stateId) throws IOException {
        CompositeKeySerializationUtils.writeKeyGroup(keyGroup, keyGroupPrefixBytes, out);
        out.writeShort(stateId);
    }

    /**
     * The namespace one request's key should encode. {@code request.getNamespace()} is {@code @Nonnull}
     * on Flink's own {@code StateRequest} but nothing enforces it; every state class here used to
     * substitute {@code defaultNamespace} for a null one unconditionally, which is correct only for a
     * {@code VoidNamespace} state (every request legitimately carries null there). For any other kind, a
     * null namespace means something upstream lost track of it, and filing it under the default would
     * hide that silently. WINDOW-AGG-FIX-PLAN.md step 5: keep this check regardless of what turns out to
     * cause the loss.
     */
    @SuppressWarnings("unchecked")
    <N> N resolveNamespace(
            StateRequest<?, ?, ?, ?> request,
            int stateId,
            N defaultNamespace,
            TypeSerializer<N> namespaceSerializer) {
        Object raw = request.getNamespace();
        if (raw != null) {
            return (N) raw;
        }
        if (namespaceSerializer instanceof VoidNamespaceSerializer _) {
            return defaultNamespace;
        }
        throw new IllegalStateException(
                "state="
                        + stateId
                        + " type="
                        + request.getRequestType()
                        + " got a request with no namespace, but its namespace serializer is "
                        + namespaceSerializer.getClass().getSimpleName()
                        + ", not VoidNamespaceSerializer. A namespaced state should never see a null "
                        + "namespace.");
    }

    /** Serializes one full state key: prefix, then key, then namespace. */
    <K, N> byte[] encode(
            DataOutputSerializer out,
            int keyGroup,
            int stateId,
            K key,
            TypeSerializer<K> keySerializer,
            N namespace,
            TypeSerializer<N> namespaceSerializer)
            throws IOException {
        out.clear();
        writePrefix(out, keyGroup, stateId);
        // Ambiguity only matters when both key and namespace are variable-length: without a length
        // prefix, ("ab","c") and ("a","bc") would serialize identically. Flink's own helper decides
        // this; reuse it.
        boolean ambiguous =
                CompositeKeySerializationUtils.isAmbiguousKeyPossible(
                        keySerializer, namespaceSerializer);
        CompositeKeySerializationUtils.writeKey(key, keySerializer, out, ambiguous);
        CompositeKeySerializationUtils.writeNameSpace(
                namespace, namespaceSerializer, out, ambiguous);
        return out.getCopyOfBuffer();
    }

    /** Same, plus a map user key appended. */
    <K, N, UK> byte[] encodeWithUserKey(
            DataOutputSerializer out,
            int keyGroup,
            int stateId,
            K key,
            TypeSerializer<K> keySerializer,
            N namespace,
            TypeSerializer<N> namespaceSerializer,
            UK userKey,
            TypeSerializer<UK> userKeySerializer)
            throws IOException {
        out.clear();
        writePrefix(out, keyGroup, stateId);
        boolean ambiguous =
                CompositeKeySerializationUtils.isAmbiguousKeyPossible(
                        keySerializer, namespaceSerializer);
        CompositeKeySerializationUtils.writeKey(key, keySerializer, out, ambiguous);
        CompositeKeySerializationUtils.writeNameSpace(
                namespace, namespaceSerializer, out, ambiguous);
        userKeySerializer.serialize(userKey, out);
        return out.getCopyOfBuffer();
    }

    /** Lower bound of a key group range, inclusive: the range's first key group with an all-zero suffix. */
    byte[] rangeStart(KeyGroupRange range) {
        byte[] b = new byte[keyGroupPrefixBytes];
        writeKeyGroupBytes(range.getStartKeyGroup(), b);
        return b;
    }

    /**
     * Upper bound, exclusive: the prefix of (last key group + 1). Exclusive because an inclusive bound
     * would need the largest key sharing the last group's prefix, which has no finite representation. If
     * the last group is the highest one, there's no successor prefix, so this returns null for "unbounded".
     */
    byte[] rangeEndExclusive(KeyGroupRange range, int numberOfKeyGroups) {
        int successor = range.getEndKeyGroup() + 1;
        if (successor >= numberOfKeyGroups) {
            return null;
        }
        byte[] b = new byte[keyGroupPrefixBytes];
        writeKeyGroupBytes(successor, b);
        return b;
    }

    private void writeKeyGroupBytes(int keyGroup, byte[] target) {
        for (int i = 0; i < keyGroupPrefixBytes; i++) {
            target[i] = (byte) (keyGroup >>> ((keyGroupPrefixBytes - i - 1) * Byte.SIZE));
        }
    }

    /** Reads the key group back out of a serialized key, for scan filtering and assertions. */
    int extractKeyGroup(byte[] slateKey) {
        return CompositeKeySerializationUtils.extractKeyGroup(keyGroupPrefixBytes, slateKey);
    }

    /** Reads the state id out of a serialized key. */
    int extractStateId(byte[] slateKey) {
        return ((slateKey[keyGroupPrefixBytes] & 0xFF) << 8)
                | (slateKey[keyGroupPrefixBytes + 1] & 0xFF);
    }

    /**
     * Overwrites the state id in a serialized key, in place: used when a scale-down copies keys out of
     * a database whose ids were assigned separately. Fixed width at a fixed offset, so the rest of the
     * key is untouched.
     */
    void writeStateId(byte[] slateKey, int stateId) {
        slateKey[keyGroupPrefixBytes] = (byte) (stateId >>> 8);
        slateKey[keyGroupPrefixBytes + 1] = (byte) stateId;
    }

    /**
     * Inserts the 2-byte state id into a canonical composite key that has none, right after the
     * key-group prefix. A RocksDB/ForSt canonical savepoint entry's key is exactly
     * {@code [keyGroup][key][namespace][userKey?]} with no state id at all, since a column family
     * carries that distinction instead (MIGRATION-PLAN.md Phase 2 fact 5); importing it is this one
     * splice, never a decode and rebuild of the key's own fields.
     */
    byte[] spliceStateId(byte[] canonicalKeyWithNoStateId, int stateId) {
        byte[] out = new byte[canonicalKeyWithNoStateId.length + 2];
        System.arraycopy(canonicalKeyWithNoStateId, 0, out, 0, keyGroupPrefixBytes);
        out[keyGroupPrefixBytes] = (byte) (stateId >>> 8);
        out[keyGroupPrefixBytes + 1] = (byte) stateId;
        System.arraycopy(
                canonicalKeyWithNoStateId,
                keyGroupPrefixBytes,
                out,
                keyGroupPrefixBytes + 2,
                canonicalKeyWithNoStateId.length - keyGroupPrefixBytes);
        return out;
    }
}
