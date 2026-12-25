package io.slatedb.flink.poc;

import io.slatedb.uniffi.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * MANUAL-KEYED-FUNCTION-PLAN.md 5b: standalone, no-Flink self-test for {@link SlateDbPinRetention} at
 * the scale the plan's own acceptance box asks for ("after 3K checkpoints no shard holds more than K
 * named pins"). Driving 3,000 real Flink checkpoints through a MiniCluster to prove this would take
 * several minutes; this drives the same eviction code directly against a real SlateDB instead, the way
 * {@code ShardedBootstrapCountingFn.notifyCheckpointComplete} does, minus Flink. The wiring into a real
 * Flink checkpoint lifecycle, and the "restore from the oldest retained checkpoint still works" half of
 * the acceptance box, are covered separately by {@code FlinkManualBootstrapRecoveryE2E}'s retention leg.
 */
public final class SlateDbPinRetentionProbe {

    static <T> T await(CompletableFuture<T> f) {
        try { return f.get(60, TimeUnit.SECONDS); } catch (Exception e) { throw new RuntimeException(e); }
    }
    static byte[] bytes(String s) { return s.getBytes(StandardCharsets.UTF_8); }

    static boolean ok = true;
    static void check(String name, boolean cond, String detail) {
        System.out.println((cond ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " — " + detail));
        if (!cond) ok = false;
    }

    static final int K = 10;
    static final int CHECKPOINTS = 3000;

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDbPinRetentionProbe (MANUAL-KEYED-FUNCTION-PLAN.md §5b) ===");
        try {
            runSelfTest();
        } catch (UnsatisfiedLinkError | NoClassDefFoundError e) {
            System.out.println("  [SKIP] native/class load failed — need JDK 22+ + -Djava.library.path. " + e);
            System.exit(2);
            return;
        }
        System.out.println();
        System.out.println(ok ? "PIN-RETENTION-PROBE PASSED ✅" : "PIN-RETENTION-PROBE FAILED ❌");
        if (!ok) System.exit(1);
    }

    static void runSelfTest() throws Exception {
        String work = Files.createTempDirectory("slatedb-pin-retention-probe-").toString().substring(1);
        try (ObjectStore store = ObjectStore.resolve("file:///")) {
            String genPath = work + "/shard-0/g0";
            Db db = await(new DbBuilder(genPath, store).build());
            Admin admin = new AdminBuilder(genPath, store).build();
            try {
                System.out.println("---- " + CHECKPOINTS + " named checkpoints through evict(), K=" + K + " ----");
                NavigableMap<Long, String> tracked = new TreeMap<>();

                // One unnamed checkpoint up front, standing in for SlateDB's own compactor (Phase 1
                // outcome): evict() must never touch it, since it never appears in `tracked`.
                CheckpointCreateResult unnamed = await(admin.createDetachedCheckpoint(new CheckpointOptions(null, null, null)));

                long start = System.nanoTime();
                for (long raw = 1; raw <= CHECKPOINTS; raw++) {
                    await(db.put(bytes("k"), bytes("v-" + raw)));
                    await(db.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE)));
                    CheckpointCreateResult cp = await(admin.createDetachedCheckpoint(
                            new CheckpointOptions(null, null, "flink-cp-" + raw)));
                    tracked.put(raw, cp.id());
                    SlateDbPinRetention.evict(admin, tracked, raw, K);
                }
                double tookSec = (System.nanoTime() - start) / 1_000_000_000.0;
                System.out.println("  " + CHECKPOINTS + " checkpoints in " + String.format("%.1f", tookSec) + "s");

                check("in-memory tracking holds exactly K=" + K + " entries after " + CHECKPOINTS + " checkpoints",
                        tracked.size() == K, "tracked=" + tracked.size());
                Set<Long> expectedKept = new TreeSet<>();
                for (long i = CHECKPOINTS - K + 1; i <= CHECKPOINTS; i++) expectedKept.add(i);
                check("kept ids are exactly the newest K raw checkpoint ids",
                        tracked.keySet().equals(expectedKept), "kept=" + tracked.keySet());

                List<Checkpoint> onDisk = await(admin.listCheckpoints(null));
                long namedOnDisk = onDisk.stream().filter(c -> c.name() != null).count();
                long unnamedOnDisk = onDisk.stream().filter(c -> c.name() == null).count();
                check("on-disk named pins match the tracked count exactly (deletion really happened, not just bookkeeping)",
                        namedOnDisk == K, "on-disk named=" + namedOnDisk);
                // SlateDB's own compactor keeps creating unnamed pins on its own schedule throughout the
                // run (observed: 100+ over 3000 checkpoints) — evict() has no business touching that
                // count either way, so the only thing to prove is that our own explicitly-created one
                // (never entered into `tracked`, so never a deletion candidate) is still there.
                check("the unnamed pin (SlateDB compactor's own, per Phase 1) survives untouched",
                        onDisk.stream().anyMatch(c -> c.id().equals(unnamed.id())),
                        "unnamed on-disk=" + unnamedOnDisk);
            } finally {
                await(db.shutdown());
                db.close();
                admin.close();
            }
        }
    }
}
