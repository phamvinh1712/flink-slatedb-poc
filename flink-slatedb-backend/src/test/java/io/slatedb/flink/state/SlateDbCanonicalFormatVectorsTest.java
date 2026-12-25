package io.slatedb.flink.state;

import org.apache.flink.api.common.state.v2.ListState;
import org.apache.flink.api.common.state.v2.ListStateDescriptor;
import org.apache.flink.api.common.state.v2.MapState;
import org.apache.flink.api.common.state.v2.MapStateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.state.CompositeKeySerializationUtils;
import org.apache.flink.runtime.state.ListDelimitedSerializer;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Byte-level format vectors for MIGRATION-PLAN.md Phase 1. Pins that this backend's on-disk formats
 * are either Flink's own canonical savepoint format outright (list), already byte-identical to
 * RocksDB's (map null flag), or a documented, mechanical transform away from it (key layout). Nothing
 * else in this suite serializes a value and diffs it against an independently-built expectation at
 * the byte level, so a format regression here would otherwise surface only as a migration failure.
 */
class SlateDbCanonicalFormatVectorsTest extends SlateDbStateTestBase {

    // ==================================================================================
    // List: this backend's serializeValue/appendSerialized against Flink's own
    // ListDelimitedSerializer, invoked directly as ground truth rather than reimplemented.
    // ==================================================================================

    @SuppressWarnings("unchecked")
    private SlateDbListTable<Long> longListTable(String name) throws Exception {
        ListState<Long> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ListStateDescriptor<>(name, LongSerializer.INSTANCE));
        return (SlateDbListTable<Long>) state;
    }

    @Test
    void serializeValueMatchesFlinksCanonicalListFormatExactly() throws Exception {
        SlateDbListTable<Long> table = longListTable("l");
        List<Long> values = List.of(1L, 2L, 3L);

        byte[] actual = table.serializeValue(values);
        byte[] expected = new ListDelimitedSerializer().serializeList(values, LongSerializer.INSTANCE);

        assertThat(actual).isEqualTo(expected);
        assertThat(new ListDelimitedSerializer().deserializeList(actual, LongSerializer.INSTANCE))
                .containsExactly(1L, 2L, 3L);
    }

    @Test
    void emptyListSerializesToAndFromAZeroLengthBlob() throws Exception {
        SlateDbListTable<Long> table = longListTable("l");

        assertThat(table.serializeValue(List.of())).isEmpty();
        assertThat(table.deserializeValue(new byte[0])).isEmpty();
    }

    @Test
    void appendSerializedSpliceMatchesWholeListReencoding() throws Exception {
        SlateDbListTable<Long> table = longListTable("l");

        byte[] current = table.serializeValue(List.of(1L, 2L));
        byte[] spliced = table.appendSerialized(current, List.of(3L, 4L));
        byte[] reencoded = table.serializeValue(List.of(1L, 2L, 3L, 4L));

        assertThat(spliced).isEqualTo(reencoded);
        assertThat(table.deserializeValue(spliced)).containsExactly(1L, 2L, 3L, 4L);
    }

    @Test
    void appendingNoElementsIsAByteForByteNoOp() throws Exception {
        SlateDbListTable<Long> table = longListTable("l");
        byte[] current = table.serializeValue(List.of(1L, 2L));

        // The trap this guards against: unconditionally splicing a delimiter before an empty append
        // would leave a dangling delimiter byte that corrupts the next real append. An empty append
        // must return the input unchanged, not input-plus-delimiter.
        assertThat(table.appendSerialized(current, List.of())).isEqualTo(current);
        assertThat(table.appendSerialized(null, List.of())).isEmpty();
    }

    @Test
    void appendingOntoAnAbsentOrEmptyBlobHasNoLeadingDelimiter() throws Exception {
        SlateDbListTable<Long> table = longListTable("l");
        byte[] direct = table.serializeValue(List.of(9L));

        assertThat(table.appendSerialized(null, List.of(9L))).isEqualTo(direct);
        assertThat(table.appendSerialized(new byte[0], List.of(9L))).isEqualTo(direct);
    }

    @SuppressWarnings("unchecked")
    private SlateDbListTable<String> stringListTable(String name) throws Exception {
        ListState<String> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new ListStateDescriptor<>(name, StringSerializer.INSTANCE));
        return (SlateDbListTable<String>) state;
    }

    @Test
    void elementBytesContainingTheDelimiterCharacterRoundTrip() throws Exception {
        // The reader is fully serializer-driven (StringSerializer reads its own length-prefixed
        // payload, then the loop consumes exactly one delimiter byte after it), so a delimiter byte
        // sitting inside an element's own data is never mistaken for a real separator.
        SlateDbListTable<String> table = stringListTable("l");
        List<String> values = List.of("a,b", ",", "c,,d", "plain");

        byte[] actual = table.serializeValue(values);
        byte[] expected = new ListDelimitedSerializer().serializeList(values, StringSerializer.INSTANCE);
        assertThat(actual).isEqualTo(expected);
        assertThat(table.deserializeValue(actual)).containsExactly("a,b", ",", "c,,d", "plain");

        byte[] appended =
                table.appendSerialized(table.serializeValue(List.of("a,b")), List.of(",", "c,,d"));
        assertThat(table.deserializeValue(appended)).containsExactly("a,b", ",", "c,,d");
    }

    @Test
    void tenThousandElementListRoundTrips() throws Exception {
        SlateDbListTable<Long> table = longListTable("l");
        List<Long> values = new ArrayList<>(10_000);
        for (long i = 0; i < 10_000; i++) {
            values.add(i);
        }

        byte[] actual = table.serializeValue(values);
        byte[] expected = new ListDelimitedSerializer().serializeList(values, LongSerializer.INSTANCE);
        assertThat(actual).isEqualTo(expected);
        assertThat(table.deserializeValue(actual)).hasSize(10_000).containsExactlyElementsOf(values);
    }

    // ==================================================================================
    // Map: this backend's null-flag value encoding against RocksDB's, byte for byte.
    // ==================================================================================

    /**
     * Reproduces {@code AbstractRocksDBState.serializeValueNullSensitive} (flink-statebackend-rocksdb
     * 2.3.0, {@code AbstractRocksDBState.java:175-183}) exactly: clear the buffer, write one boolean
     * byte for "is null", then the value's own serialized bytes if it isn't. The real method is
     * package-private in {@code org.apache.flink.state.rocksdb}, unreachable from here even with the
     * dependency on the classpath, so this is as close as a same-module test can get to calling it
     * directly. {@link SlateDbMapState#serializeValue} has the identical structure and is exercised
     * for real below, not reproduced - only RocksDB's side needs a stand-in.
     */
    private static <T> byte[] rocksDbNullSensitiveOracle(T value, TypeSerializer<T> serializer)
            throws IOException {
        DataOutputSerializer out = new DataOutputSerializer(32);
        out.writeBoolean(value == null);
        if (value != null) {
            serializer.serialize(value, out);
        }
        return out.getCopyOfBuffer();
    }

    @SuppressWarnings("unchecked")
    private SlateDbMapTable<String, String> stringMapTable(String name) throws Exception {
        MapState<String, String> state =
                keyedBackend.getOrCreateKeyedState(
                        VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE,
                        new MapStateDescriptor<>(name, StringSerializer.INSTANCE, StringSerializer.INSTANCE));
        return (SlateDbMapTable<String, String>) state;
    }

    @Test
    void mapValueNullFlagIsByteIdenticalToRocksDbs() throws Exception {
        SlateDbMapTable<String, String> table = stringMapTable("m");

        byte[] present = table.serializeValue("v1");
        byte[] absent = table.serializeValue(null);

        assertThat(present).isEqualTo(rocksDbNullSensitiveOracle("v1", StringSerializer.INSTANCE));
        assertThat(absent).isEqualTo(rocksDbNullSensitiveOracle(null, StringSerializer.INSTANCE));
        assertThat(table.deserializeValue(present)).isEqualTo("v1");
        assertThat(table.deserializeValue(absent)).isNull();
    }

    // ==================================================================================
    // Key layout: SlateDbKeyEncoder's output against Flink's own CompositeKeySerializationUtils,
    // with the 2 state-id bytes spliced out (or in) at a fixed offset.
    // ==================================================================================

    // Widths 128 and 129 are the exact computeRequiredBytesInKeyGroupPrefix boundary (1 byte up to
    // 128, 2 above it) - the tightest possible check that the splice offset tracks the width switch.

    @Test
    void keyLayoutIsCanonicalCompositeKeyPlusTwoStateIdBytesForAFixedLengthKey() throws Exception {
        for (int numberOfKeyGroups : new int[] {128, 129}) {
            assertKeySplice(numberOfKeyGroups, 42, IntSerializer.INSTANCE, 7L, LongSerializer.INSTANCE);
        }
    }

    @Test
    void keyLayoutIsCanonicalCompositeKeyPlusTwoStateIdBytesForAVariableLengthKey() throws Exception {
        for (int numberOfKeyGroups : new int[] {128, 129}) {
            assertKeySplice(
                    numberOfKeyGroups, "some-key", StringSerializer.INSTANCE, "ns", StringSerializer.INSTANCE);
        }
    }

    private static <K, N> void assertKeySplice(
            int numberOfKeyGroups,
            K key,
            TypeSerializer<K> keySerializer,
            N namespace,
            TypeSerializer<N> namespaceSerializer)
            throws Exception {
        SlateDbKeyEncoder encoder = new SlateDbKeyEncoder(numberOfKeyGroups);
        int keyGroupPrefixBytes = encoder.getKeyGroupPrefixBytes();
        int keyGroup = 5;
        int stateId = 0x1234;

        byte[] slateKey =
                encoder.encode(
                        new DataOutputSerializer(32),
                        keyGroup,
                        stateId,
                        key,
                        keySerializer,
                        namespace,
                        namespaceSerializer);

        byte[] canonical =
                canonicalCompositeKey(
                        keyGroup, keyGroupPrefixBytes, key, keySerializer, namespace, namespaceSerializer);
        byte[] expected = spliceStateId(canonical, keyGroupPrefixBytes, stateId);

        assertThat(slateKey).isEqualTo(expected);
        assertThat(encoder.extractStateId(slateKey)).isEqualTo(stateId);
        assertThat(encoder.extractKeyGroup(slateKey)).isEqualTo(keyGroup);
    }

    /**
     * Builds a key exactly the way {@link CompositeKeySerializationUtils} itself does, with no state
     * id - what a RocksDB/ForSt backend would write for the same (key group, key, namespace).
     */
    private static <K, N> byte[] canonicalCompositeKey(
            int keyGroup,
            int keyGroupPrefixBytes,
            K key,
            TypeSerializer<K> keySerializer,
            N namespace,
            TypeSerializer<N> namespaceSerializer)
            throws IOException {
        DataOutputSerializer out = new DataOutputSerializer(32);
        CompositeKeySerializationUtils.writeKeyGroup(keyGroup, keyGroupPrefixBytes, out);
        boolean ambiguous =
                CompositeKeySerializationUtils.isAmbiguousKeyPossible(keySerializer, namespaceSerializer);
        CompositeKeySerializationUtils.writeKey(key, keySerializer, out, ambiguous);
        CompositeKeySerializationUtils.writeNameSpace(namespace, namespaceSerializer, out, ambiguous);
        return out.getCopyOfBuffer();
    }

    private static byte[] spliceStateId(byte[] canonical, int keyGroupPrefixBytes, int stateId) {
        byte[] out = new byte[canonical.length + 2];
        System.arraycopy(canonical, 0, out, 0, keyGroupPrefixBytes);
        out[keyGroupPrefixBytes] = (byte) (stateId >>> 8);
        out[keyGroupPrefixBytes + 1] = (byte) stateId;
        System.arraycopy(
                canonical,
                keyGroupPrefixBytes,
                out,
                keyGroupPrefixBytes + 2,
                canonical.length - keyGroupPrefixBytes);
        return out;
    }
}
