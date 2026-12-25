package io.slatedb.flink.poc;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * MANUAL-KEYED-FUNCTION-PLAN.md §3a: one reserved key per database, written in snapshotState before the
 * flush, recording the physical layout the writer assumed. A bootstrap reads it before adopting a shard
 * and refuses a mismatch instead of misinterpreting someone else's key encoding.
 *
 * The key's first two bytes are 0xFF, chosen so it sorts above every real key when a probe's key-group
 * prefix fits in one byte and MAXP &lt;= 255 (Traps: "MAXP &gt; 255 changes the answer"). At MAXP 256 the
 * top key group's byte is also 0xFF, so ordering alone no longer proves the marker is out of band — any
 * code that scans a whole database MUST skip this exact key by equality (see {@link #isMarkerKey}) rather
 * than assume it sorts outside the scanned range.
 */
final class SlateDbManualLayoutMarker {

    static final byte[] KEY = buildKey();
    private static final short FORMAT_VERSION = 2;

    private SlateDbManualLayoutMarker() {}

    private static byte[] buildKey() {
        byte[] tag = "manual-layout".getBytes(StandardCharsets.UTF_8);
        byte[] key = new byte[2 + tag.length];
        key[0] = (byte) 0xFF;
        key[1] = (byte) 0xFF;
        System.arraycopy(tag, 0, key, 2, tag.length);
        return key;
    }

    static boolean isMarkerKey(byte[] key) {
        return Arrays.equals(key, KEY);
    }

    /** {@code lineageBase}: MANUAL-KEYED-FUNCTION-PLAN.md §3b amendment / Phase 5a. 0 on a truly fresh
     *  start; set to the discovered cut id when a bootstrap creates this generation, and carried forward
     *  unchanged across ordinary restores. Pins are named {@code flink-cp-<lineageBase + flinkCheckpointId>},
     *  which keeps one monotonic id space across a whole bootstrap chain even though every fresh Flink job
     *  submission restarts {@code flinkCheckpointId} at 1. */
    record Layout(int maxParallelism, int shardCount, int shardIndex, String layoutName, long lineageBase) {}

    static byte[] encode(Layout layout) {
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bos);
            out.writeShort(FORMAT_VERSION);
            out.writeInt(layout.maxParallelism());
            out.writeInt(layout.shardCount());
            out.writeInt(layout.shardIndex());
            out.writeUTF(layout.layoutName());
            out.writeLong(layout.lineageBase());
            return bos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static Layout decode(byte[] bytes) {
        try {
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
            short version = in.readShort();
            if (version != FORMAT_VERSION) {
                throw new IllegalStateException("manual-layout marker has formatVersion " + version
                        + ", this reader only understands " + FORMAT_VERSION);
            }
            int maxParallelism = in.readInt();
            int shardCount = in.readInt();
            int shardIndex = in.readInt();
            String layoutName = in.readUTF();
            long lineageBase = in.readLong();
            return new Layout(maxParallelism, shardCount, shardIndex, layoutName, lineageBase);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
