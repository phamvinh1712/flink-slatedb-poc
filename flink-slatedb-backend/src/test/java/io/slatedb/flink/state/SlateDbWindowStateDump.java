package io.slatedb.flink.state;

import io.slatedb.uniffi.DbIterator;
import io.slatedb.uniffi.DbReader;
import io.slatedb.uniffi.DbReaderBuilder;
import io.slatedb.uniffi.KeyRange;
import io.slatedb.uniffi.KeyValue;
import io.slatedb.uniffi.ObjectStore;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * Dumps one subtask's SlateDB database as a per-(state id, key group, namespace) histogram, decoded with
 * the same {@link SlateDbKeyEncoder} layout the backend itself writes: key-group and state-id prefix,
 * then the key, then the namespace. WINDOW-AGG-FIX-PLAN.md step 3.
 *
 * <p>The namespace decode is a heuristic, not a general-purpose one: it reads the last 8 bytes of the key
 * as a big-endian long whenever the key is long enough, which is only meaningful for a non-map state
 * whose namespace serializer is fixed-width 8 bytes - a {@code Long} window end, which is what the
 * window aggregate's accumulator state uses (plan §2 fact 8). Against a {@code VoidNamespace} state (no
 * namespace bytes at all) or a map state (a user key follows the namespace) those trailing 8 bytes are
 * part of something else, and the printed value is noise, not a namespace.
 *
 * <p>Opens a {@link DbReader} rather than the writer {@code Db}, so it never contends with a still-open
 * writer and never needs a checkpoint id: {@code DbReaderBuilder} reads the latest manifest when
 * {@code withCheckpointId} is never called.
 *
 * <pre>
 * mvn -q test-compile
 * java --enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native \
 *      -cp "target/classes:target/test-classes:$(cat cp.txt)" \
 *      io.slatedb.flink.state.SlateDbWindowStateDump /abs/path/to/g0
 * </pre>
 */
public class SlateDbWindowStateDump {

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("usage: SlateDbWindowStateDump <dbPath> [storeUri] [numberOfKeyGroups]");
            System.exit(2);
        }
        String dbPath = args[0];
        String storeUri = args.length > 1 ? args[1] : "file:///";
        int numberOfKeyGroups = args.length > 2 ? Integer.parseInt(args[2]) : 128;
        SlateDbKeyEncoder keyEncoder = new SlateDbKeyEncoder(numberOfKeyGroups);
        int prefixBytes = keyEncoder.getPrefixBytes();

        System.out.println("=== SlateDB window state dump: " + dbPath + " ===");

        // bucket "state=<id> kg=<keyGroup> ns=<value>" -> {entryCount, totalValueBytes}
        Map<String, long[]> histogram = new LinkedHashMap<>();
        long totalEntries = 0;
        try (ObjectStore store = ObjectStore.resolve(storeUri);
                DbReaderBuilder builder = new DbReaderBuilder(dbPath, store)) {
            DbReader reader = builder.build().get();
            try {
                DbIterator iterator = reader.scan(new KeyRange(null, false, null, false)).get();
                try {
                    for (KeyValue kv = iterator.next().get(); kv != null; kv = iterator.next().get()) {
                        totalEntries++;
                        byte[] key = kv.key();
                        int keyGroup = keyEncoder.extractKeyGroup(key);
                        int stateId = keyEncoder.extractStateId(key);
                        String ns;
                        if (key.length - prefixBytes >= 8) {
                            long asLong = decodeBigEndianLong(key, key.length - 8);
                            ns = asLong == Long.MIN_VALUE ? "MIN_VALUE" : String.valueOf(asLong);
                        } else {
                            ns = "n/a(key too short)";
                        }
                        String bucket = "state=" + stateId + " kg=" + keyGroup + " ns=" + ns;
                        long[] entry = histogram.computeIfAbsent(bucket, k -> new long[2]);
                        entry[0]++;
                        entry[1] += kv.value() == null ? 0 : kv.value().length;
                    }
                } finally {
                    iterator.close();
                }
            } finally {
                reader.shutdown().get();
                reader.close();
            }
        }

        System.out.println("Total entries: " + totalEntries);
        System.out.println();
        for (Map.Entry<String, long[]> e : new TreeMap<>(histogram).entrySet()) {
            System.out.printf(
                    "  %-45s entries=%-6d totalValueBytes=%d%n", e.getKey(), e.getValue()[0], e.getValue()[1]);
        }
    }

    private static long decodeBigEndianLong(byte[] bytes, int offset) {
        long v = 0;
        for (int i = 0; i < 8; i++) {
            v = (v << 8) | (bytes[offset + i] & 0xFFL);
        }
        return v;
    }
}
