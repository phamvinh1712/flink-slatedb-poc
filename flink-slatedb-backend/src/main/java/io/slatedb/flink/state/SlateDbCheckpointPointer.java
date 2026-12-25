package io.slatedb.flink.state;

import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeOffsets;
import org.apache.flink.runtime.state.KeyGroupsStateHandle;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.StreamStateHandle;
import org.apache.flink.runtime.state.memory.ByteStreamStateHandle;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * What a SlateDB checkpoint looks like from Flink's side: a database path, a detached-checkpoint id, and
 * the key groups it covers, with no files copied since the data already lives in the object store and
 * the checkpoint is a pinned manifest. Flink's {@code MetadataV2V3SerializerBase} throws on any
 * {@code KeyedStateHandle} type it doesn't know, so this pointer serializes as bytes into a
 * {@link ByteStreamStateHandle} wrapped in a {@link KeyGroupsStateHandle}, a type the serializer already
 * handles, at about a hundred bytes. The {@link KeyGroupRangeOffsets} are always zero: the handle type
 * requires them but nothing reads them back, since SlateDB clips a range through the clone's
 * projection, not by seeking to an offset.
 *
 * @param dbPath the SlateDB database path this checkpoint was taken against
 * @param slateCheckpointId the detached-checkpoint id inside that database
 * @param keyGroupRange the key groups this checkpoint covers
 * @param checkpointId the Flink checkpoint id this pointer belongs to
 * @param stateIds state name to the numeric id its keys carry, handed out in registration order; since
 *     registration order belongs to the running job, not the state, a restart that registers states in
 *     a different order would otherwise put the wrong id in every key written before the restore. Empty
 *     for a version 1 handle.
 */
record SlateDbCheckpointPointer(
        String dbPath,
        String slateCheckpointId,
        KeyGroupRange keyGroupRange,
        long checkpointId,
        Map<String, Integer> stateIds) {

    private static final int MAGIC = 0x5D8BC0DE;

    /** Version 1 had no state-id map. Version 2 appends it. */
    private static final int VERSION = 2;

    SlateDbCheckpointPointer {
        stateIds = Map.copyOf(stateIds);
    }

    /** Wraps this pointer in a handle type Flink's metadata serializer accepts. */
    KeyedStateHandle toKeyedStateHandle() throws IOException {
        DataOutputSerializer out = new DataOutputSerializer(128);
        out.writeInt(MAGIC);
        out.writeInt(VERSION);
        writeString(out, dbPath);
        writeString(out, slateCheckpointId);
        out.writeInt(keyGroupRange.getStartKeyGroup());
        out.writeInt(keyGroupRange.getNumberOfKeyGroups());
        out.writeLong(checkpointId);
        out.writeInt(stateIds.size());
        for (Map.Entry<String, Integer> entry : stateIds.entrySet()) {
            writeString(out, entry.getKey());
            out.writeInt(entry.getValue());
        }

        StreamStateHandle delegate =
                new ByteStreamStateHandle(
                        "slatedb-" + slateCheckpointId + "-kg"
                                + keyGroupRange.getStartKeyGroup()
                                + "-"
                                + keyGroupRange.getEndKeyGroup(),
                        out.getCopyOfBuffer());
        return new KeyGroupsStateHandle(new KeyGroupRangeOffsets(keyGroupRange), delegate);
    }

    /**
     * Reads a pointer back out of a restore handle; empty when the handle came from another backend, so
     * a restore from a HashMap or ForSt checkpoint reports as a mismatch instead of a garbled parse.
     */
    static Optional<SlateDbCheckpointPointer> fromKeyedStateHandle(KeyedStateHandle handle)
            throws IOException {
        if (!(handle instanceof KeyGroupsStateHandle h)) {
            return Optional.empty();
        }
        StreamStateHandle delegate = h.getDelegateStateHandle();
        byte[] bytes;
        Optional<byte[]> inMemory = delegate.asBytesIfInMemory();
        if (inMemory.isPresent()) {
            bytes = inMemory.get();
        } else {
            try (InputStream in = delegate.openInputStream()) {
                bytes = in.readAllBytes();
            }
        }
        if (bytes.length < 8) {
            return Optional.empty();
        }
        DataInputDeserializer in = new DataInputDeserializer(bytes);
        if (in.readInt() != MAGIC) {
            return Optional.empty();
        }
        int version = in.readInt();
        if (version > VERSION) {
            throw new IOException(
                    "SlateDB state handle version " + version + " cannot be read by version " + VERSION);
        }
        String dbPath = readString(in);
        String slateCheckpointId = readString(in);
        int start = in.readInt();
        int count = in.readInt();
        long checkpointId = in.readLong();

        // Version 1 wrote nothing past the checkpoint id; its ids were whatever registration order
        // produced and can't be recovered, so the restored run assigns its own, same as version 1 always did.
        Map<String, Integer> stateIds = new HashMap<>();
        if (version >= 2) {
            int entries = in.readInt();
            for (int i = 0; i < entries; i++) {
                String name = readString(in);
                stateIds.put(name, in.readInt());
            }
        }

        return Optional.of(
                new SlateDbCheckpointPointer(
                        dbPath,
                        slateCheckpointId,
                        new KeyGroupRange(start, start + count - 1),
                        checkpointId,
                        stateIds));
    }

    private static void writeString(DataOutputSerializer out, String s) throws IOException {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }

    private static String readString(DataInputDeserializer in) throws IOException {
        byte[] b = new byte[in.readInt()];
        in.readFully(b);
        return new String(b, StandardCharsets.UTF_8);
    }
}
