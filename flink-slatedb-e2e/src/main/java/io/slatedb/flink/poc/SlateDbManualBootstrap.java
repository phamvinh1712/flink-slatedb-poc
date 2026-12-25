package io.slatedb.flink.poc;

import io.slatedb.uniffi.*;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * MANUAL-KEYED-FUNCTION-PLAN.md §3b: finds the newest Flink checkpoint id that has a named pin in
 * EVERY shard's database — across however many generations (job-attempt directories) each shard has
 * accumulated — and validates every shard's layout marker at that id against the caller's expectation.
 *
 * Read-only: never constructs a {@link DbBuilder} or a {@link WriteBatch}. A shard's data lives at
 * {@code shardPath + "/g" + N} for generation N, the same convention {@code SlateDbResource.freeGeneration}
 * uses on the backend route, so both routes describe an on-disk layout the same way.
 */
final class SlateDbManualBootstrap {

    static final String GENERATION_PREFIX = "/g";
    private static final int MAX_GENERATION_PROBE = 1024;   // matches SlateDbResource.freeGeneration's own bound
    private static final Pattern PIN_NAME = Pattern.compile("^flink-cp-(\\d+)$");

    private SlateDbManualBootstrap() {}

    private static <T> T await(CompletableFuture<T> f) {
        try { return f.get(60, TimeUnit.SECONDS); } catch (Exception e) { throw new RuntimeException(e); }
    }

    /** Where one Flink checkpoint id's pin lives: which generation, and the SlateDB checkpoint id inside it. */
    record Pin(String genPath, String slateCheckpointId) {}

    /** One shard's raw discovery: every generation found (oldest first), and every {@code flink-cp-<id>}
     *  pin across all of them merged into one map. A later generation's pin wins a same-id collision,
     *  since generations are visited oldest-first and collisions are not expected in practice. */
    record ShardScan(String shardPath, List<String> generations, Map<Long, Pin> pinsByFlinkCheckpointId) {
        long newestId() {
            return pinsByFlinkCheckpointId.keySet().stream().mapToLong(Long::longValue).max().orElse(-1);
        }
    }

    /** What this job expects every shard's layout marker to say, at the chosen cut. */
    record LayoutExpectation(int maxParallelism, int shardCount, String layoutName) {}

    /** One shard's slice of the chosen cut: where to clone from, and at which SlateDB checkpoint id. */
    record ShardCut(String shardPath, String genPath, String slateCheckpointId, long flinkCheckpointId) {}

    /** {@code readManifest(null)} is the existence check: null on an empty path in about a millisecond;
     *  {@code listCheckpoints} throws instead and costs far more finding that out — same trick
     *  {@code SlateDbResource.freeGeneration} uses on the backend route. */
    private static boolean databaseExistsAt(ObjectStore store, String path) throws Exception {
        try (Admin probe = new AdminBuilder(path, store).build()) {
            return await(probe.readManifest(null)) != null;
        }
    }

    private static List<String> occupiedGenerations(ObjectStore store, String shardPath) throws Exception {
        List<String> gens = new ArrayList<>();
        for (int g = 0; g < MAX_GENERATION_PROBE; g++) {
            String candidate = shardPath + GENERATION_PREFIX + g;
            if (!databaseExistsAt(store, candidate)) break;
            gens.add(candidate);
        }
        return gens;
    }

    /** Scans one shard: every generation it has, and every named pin across all of them. Never throws
     *  on an empty shard (zero generations) — callers that treat that as fatal check for it themselves,
     *  so a dry-run print can still show "0 generations" instead of aborting. */
    static ShardScan scanShard(ObjectStore store, String shardPath) throws Exception {
        List<String> generations = occupiedGenerations(store, shardPath);
        Map<Long, Pin> pins = new LinkedHashMap<>();
        for (String genPath : generations) {
            try (Admin admin = new AdminBuilder(genPath, store).build()) {
                for (Checkpoint cp : await(admin.listCheckpoints(null))) {
                    Matcher m = PIN_NAME.matcher(cp.name() == null ? "" : cp.name());
                    if (m.matches()) {
                        pins.put(Long.parseLong(m.group(1)), new Pin(genPath, cp.id()));
                    }
                }
            }
        }
        return new ShardScan(shardPath, generations, pins);
    }

    /** Reads the manual-layout marker at one checkpoint of one generation. Read-only: a {@link DbReader}
     *  pinned to {@code slateCheckpointId}, never a {@link DbBuilder}. Null if the key isn't there at all. */
    static SlateDbManualLayoutMarker.Layout readLayoutMarker(ObjectStore store, String genPath, String slateCheckpointId)
            throws Exception {
        try (DbReaderBuilder rb = new DbReaderBuilder(genPath, store)) {
            rb.withCheckpointId(slateCheckpointId);
            DbReader reader = await(rb.build());
            try {
                byte[] v = await(reader.get(SlateDbManualLayoutMarker.KEY));
                return v == null ? null : SlateDbManualLayoutMarker.decode(v);
            } finally {
                await(reader.shutdown());
                reader.close();
            }
        }
    }

    /**
     * MANUAL-KEYED-FUNCTION-PLAN.md §3b: the highest Flink checkpoint id with a named pin in every shard,
     * with every shard's layout marker at that id validated against {@code expected}.
     *
     * <p>Fails fast and specifically on three things: a shard with no generation at all (names it), no id
     * common to every shard (lists each shard's own newest id), and a layout marker that doesn't match
     * {@code expected} (names both the found and the expected layout).
     */
    static Map<String, ShardCut> newestCommonCut(ObjectStore store, List<String> shardPaths,
                                                  LayoutExpectation expected) throws Exception {
        if (shardPaths.isEmpty()) {
            throw new IllegalArgumentException("SlateDbManualBootstrap: no shard paths given");
        }

        List<ShardScan> scans = new ArrayList<>();
        for (String shardPath : shardPaths) {
            ShardScan scan = scanShard(store, shardPath);
            if (scan.generations().isEmpty()) {
                throw new IllegalStateException("SlateDbManualBootstrap: shard " + shardPath
                        + " has no generation with a database at all — nothing was ever written there");
            }
            scans.add(scan);
        }

        long cut = -1;
        outer:
        for (long candidate : scans.get(0).pinsByFlinkCheckpointId().keySet()) {
            for (ShardScan scan : scans) {
                if (!scan.pinsByFlinkCheckpointId().containsKey(candidate)) continue outer;
            }
            if (candidate > cut) cut = candidate;
        }
        if (cut < 0) {
            StringBuilder sb = new StringBuilder("SlateDbManualBootstrap: no Flink checkpoint id has a named "
                    + "pin in every shard. Newest id per shard: ");
            for (ShardScan scan : scans) {
                long newest = scan.newestId();
                sb.append(scan.shardPath()).append("=").append(newest < 0 ? "none" : newest).append(" ");
            }
            throw new IllegalStateException(sb.toString().trim());
        }

        Map<String, ShardCut> result = new LinkedHashMap<>();
        for (ShardScan scan : scans) {
            Pin pin = scan.pinsByFlinkCheckpointId().get(cut);
            SlateDbManualLayoutMarker.Layout layout = readLayoutMarker(store, pin.genPath(), pin.slateCheckpointId());
            if (layout == null) {
                throw new IllegalStateException("SlateDbManualBootstrap: shard " + scan.shardPath()
                        + " at cut " + cut + " (" + pin.genPath() + "@" + pin.slateCheckpointId()
                        + ") has no manual-layout marker at all");
            }
            if (layout.maxParallelism() != expected.maxParallelism()
                    || layout.shardCount() != expected.shardCount()
                    || !layout.layoutName().equals(expected.layoutName())) {
                throw new IllegalStateException("SlateDbManualBootstrap: layout mismatch at shard "
                        + scan.shardPath() + " cut " + cut + " — found maxParallelism=" + layout.maxParallelism()
                        + " shardCount=" + layout.shardCount() + " layoutName=" + layout.layoutName()
                        + ", expected maxParallelism=" + expected.maxParallelism() + " shardCount="
                        + expected.shardCount() + " layoutName=" + expected.layoutName());
            }
            result.put(scan.shardPath(), new ShardCut(scan.shardPath(), pin.genPath(), pin.slateCheckpointId(), cut));
        }
        return result;
    }
}
