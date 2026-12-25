package io.slatedb.flink.poc;

import io.slatedb.uniffi.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

/**
 * MANUAL-KEYED-FUNCTION-PLAN.md Phase 2: standalone, read-only dry-run for {@link SlateDbManualBootstrap}.
 * Doubles as the operator's discovery debugging tool (Phase 3) and, with no arguments, as its own
 * self-test — it writes a small fixture in the exact on-disk shape Phase 1 established (named
 * {@code flink-cp-<id>} pins plus a {@code manual-layout} marker, one shard directory per key range,
 * one {@code /g<N>} generation per attempt) and then discovers a cut from it, so the Acceptance boxes
 * below don't depend on a real Flink job having run first.
 *
 * Usage: {@code SlateDbManualBootstrapProbe <storeUri> <shardPathPrefix> <shardCount> <maxParallelism> <layoutName>}
 * — shard i is discovered at {@code shardPathPrefix + i}. No arguments runs the self-test instead.
 */
public final class SlateDbManualBootstrapProbe {

    static <T> T await(CompletableFuture<T> f) {
        try { return f.get(60, TimeUnit.SECONDS); } catch (Exception e) { throw new RuntimeException(e); }
    }
    static byte[] bytes(String s) { return s.getBytes(StandardCharsets.UTF_8); }

    static boolean ok = true;
    static void check(String name, boolean cond, String detail) {
        System.out.println((cond ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " — " + detail));
        if (!cond) ok = false;
    }

    interface ThrowingAction { void run() throws Exception; }

    static void expectFailure(String name, ThrowingAction action, String... expectedSubstrings) {
        try {
            action.run();
            check(name, false, "expected an exception but none was thrown");
        } catch (Exception e) {
            String msg = e.getMessage() == null ? "" : e.getMessage();
            boolean allPresent = true;
            for (String s : expectedSubstrings) if (!msg.contains(s)) allPresent = false;
            check(name, allPresent, "message=" + msg);
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDbManualBootstrapProbe (MANUAL-KEYED-FUNCTION-PLAN.md §3b/Phase 2) ===");
        try {
            if (args.length == 0) {
                runSelfTest();
            } else if (args.length == 5) {
                runDryRun(args[0], args[1], Integer.parseInt(args[2]), Integer.parseInt(args[3]), args[4]);
            } else {
                System.err.println("usage: SlateDbManualBootstrapProbe <storeUri> <shardPathPrefix> "
                        + "<shardCount> <maxParallelism> <layoutName>  (no args: self-test)");
                System.exit(2);
                return;
            }
        } catch (UnsatisfiedLinkError | NoClassDefFoundError e) {
            System.out.println("  [SKIP] native/class load failed — need JDK 22+ + -Djava.library.path. " + e);
            System.exit(2);
            return;
        }
        System.out.println();
        System.out.println(ok ? "MANUAL-BOOTSTRAP-PROBE PASSED ✅" : "MANUAL-BOOTSTRAP-PROBE FAILED ❌");
        if (!ok) System.exit(1);
    }

    // ---- real, read-only dry-run against an on-disk store ----

    static void runDryRun(String storeUri, String shardPathPrefix, int shardCount, int maxParallelism,
                          String layoutName) throws Exception {
        List<String> shardPaths = IntStream.range(0, shardCount)
                .mapToObj(i -> shardPathPrefix + i).toList();
        SlateDbManualBootstrap.LayoutExpectation expected =
                new SlateDbManualBootstrap.LayoutExpectation(maxParallelism, shardCount, layoutName);
        try (ObjectStore store = ObjectStore.resolve(storeUri)) {
            printDiscovery(store, shardPaths, expected);
        }
    }

    /** Prints, read-only: shards found, generations per shard, pins per generation, the chosen cut, and
     *  each layout marker (Phase 2 step 2). Never throws on a bad cut — prints the failure and moves on. */
    static void printDiscovery(ObjectStore store, List<String> shardPaths,
                               SlateDbManualBootstrap.LayoutExpectation expected) throws Exception {
        System.out.println("  shards found: " + shardPaths.size() + " " + shardPaths);
        for (String shardPath : shardPaths) {
            SlateDbManualBootstrap.ShardScan scan = SlateDbManualBootstrap.scanShard(store, shardPath);
            System.out.println("  shard " + shardPath + ": " + scan.generations().size() + " generation(s)");
            for (String genPath : scan.generations()) {
                try (Admin admin = new AdminBuilder(genPath, store).build()) {
                    List<String> names = await(admin.listCheckpoints(null)).stream().map(Checkpoint::name).toList();
                    System.out.println("    " + genPath + " pins=" + names);
                }
            }
        }
        try {
            Map<String, SlateDbManualBootstrap.ShardCut> cut =
                    SlateDbManualBootstrap.newestCommonCut(store, shardPaths, expected);
            long cutId = cut.values().iterator().next().flinkCheckpointId();
            System.out.println("  chosen cut = " + cutId);
            for (Map.Entry<String, SlateDbManualBootstrap.ShardCut> e : cut.entrySet()) {
                SlateDbManualBootstrap.ShardCut sc = e.getValue();
                SlateDbManualLayoutMarker.Layout layout =
                        SlateDbManualBootstrap.readLayoutMarker(store, sc.genPath(), sc.slateCheckpointId());
                System.out.println("    " + e.getKey() + " @ " + sc.genPath() + "#" + sc.slateCheckpointId()
                        + " layout=" + layout);
            }
        } catch (Exception e) {
            System.out.println("  NO CUT: " + e.getMessage());
        }
    }

    // ---- self-test: write a Phase-1-shaped fixture, then discover it ----

    static final int MAXP = 24;
    static final int SHARD_COUNT = 3;
    static final String LAYOUT_NAME = "fixture-layout/v1";

    static void runSelfTest() throws Exception {
        String work = Files.createTempDirectory("slatedb-manual-bootstrap-probe-").toString().substring(1);
        try (ObjectStore store = ObjectStore.resolve("file:///")) {

            System.out.println("---- positive: cut spans a restart (2 generations on shard 0) ----");
            String p0 = work + "/pos-shard-0", p1 = work + "/pos-shard-1", p2 = work + "/pos-shard-2";
            writeFixtureGeneration(store, p0 + "/g0", new int[]{1, 2, 3}, layoutFor(0));
            writeFixtureGeneration(store, p0 + "/g1", new int[]{4, 5}, layoutFor(0));
            writeFixtureGeneration(store, p1 + "/g0", new int[]{1, 2, 3, 4, 5}, layoutFor(1));
            writeFixtureGeneration(store, p2 + "/g0", new int[]{1, 2, 3, 4, 5}, layoutFor(2));
            List<String> posShards = List.of(p0, p1, p2);
            SlateDbManualBootstrap.LayoutExpectation expected =
                    new SlateDbManualBootstrap.LayoutExpectation(MAXP, SHARD_COUNT, LAYOUT_NAME);
            printDiscovery(store, posShards, expected);
            Map<String, SlateDbManualBootstrap.ShardCut> cut =
                    SlateDbManualBootstrap.newestCommonCut(store, posShards, expected);
            check("positive: cut = newest id common to all shards (5, via shard 0's 2nd generation)",
                    cut.values().stream().allMatch(c -> c.flinkCheckpointId() == 5),
                    "cut=" + cut);
            check("positive: shard 0's cut resolved into its 2nd generation",
                    cut.get(p0).genPath().equals(p0 + "/g1"), "genPath=" + cut.get(p0).genPath());

            System.out.println("---- negative: no common id (disjoint pin sets) ----");
            String n0 = work + "/neg1-shard-0", n1 = work + "/neg1-shard-1", n2 = work + "/neg1-shard-2";
            writeFixtureGeneration(store, n0 + "/g0", new int[]{1, 2, 3}, layoutFor(0));
            writeFixtureGeneration(store, n1 + "/g0", new int[]{4, 5, 6}, layoutFor(1));
            writeFixtureGeneration(store, n2 + "/g0", new int[]{7, 8, 9}, layoutFor(2));
            List<String> negShards1 = List.of(n0, n1, n2);
            expectFailure("negative: no common id names each shard's own newest",
                    () -> SlateDbManualBootstrap.newestCommonCut(store, negShards1, expected),
                    "no Flink checkpoint id has a named pin in every shard", n0 + "=3", n1 + "=6", n2 + "=9");

            System.out.println("---- negative: layout mismatch ----");
            String m0 = work + "/neg2-shard-0", m1 = work + "/neg2-shard-1", m2 = work + "/neg2-shard-2";
            writeFixtureGeneration(store, m0 + "/g0", new int[]{1, 2, 3}, layoutFor(0));
            writeFixtureGeneration(store, m1 + "/g0", new int[]{1, 2, 3}, layoutFor(1));
            writeFixtureGeneration(store, m2 + "/g0", new int[]{1, 2, 3},
                    new SlateDbManualLayoutMarker.Layout(MAXP, SHARD_COUNT, 2, "other-layout/v1", 0L));
            List<String> negShards2 = List.of(m0, m1, m2);
            expectFailure("negative: layout mismatch names both the found and expected layout",
                    () -> SlateDbManualBootstrap.newestCommonCut(store, negShards2, expected),
                    "layout mismatch", m2, "other-layout/v1", LAYOUT_NAME);

            System.out.println("---- negative: empty path (a shard nothing ever wrote to) ----");
            String e0 = work + "/neg3-shard-0", e1 = work + "/neg3-shard-1", e2 = work + "/neg3-shard-2";
            writeFixtureGeneration(store, e0 + "/g0", new int[]{1, 2, 3}, layoutFor(0));
            writeFixtureGeneration(store, e1 + "/g0", new int[]{1, 2, 3}, layoutFor(1));
            Files.createDirectories(Path.of("/" + e2));   // directory exists, but no SlateDB ever wrote there
            List<String> negShards3 = List.of(e0, e1, e2);
            expectFailure("negative: empty path names which shard",
                    () -> SlateDbManualBootstrap.newestCommonCut(store, negShards3, expected),
                    "no generation with a database at all", e2);

        } catch (UnsatisfiedLinkError | NoClassDefFoundError e) {
            System.out.println("  [SKIP] native/class load failed — need JDK 22+ + -Djava.library.path. " + e);
            System.exit(2);
        }
    }

    static SlateDbManualLayoutMarker.Layout layoutFor(int shardIndex) {
        return new SlateDbManualLayoutMarker.Layout(MAXP, SHARD_COUNT, shardIndex, LAYOUT_NAME, 0L);
    }

    /** Writes one generation directory exactly like a real snapshotState call would: for each synthetic
     *  Flink checkpoint id, a write, the layout marker, a MEMTABLE flush, then a named detached checkpoint. */
    static void writeFixtureGeneration(ObjectStore store, String genPath, int[] flinkCheckpointIds,
                                       SlateDbManualLayoutMarker.Layout layout) throws Exception {
        Db db = await(new DbBuilder(genPath, store).build());
        Admin admin = new AdminBuilder(genPath, store).build();
        try {
            for (int id : flinkCheckpointIds) {
                await(db.put(bytes("k-" + id), bytes("v-" + id)));
                await(db.put(SlateDbManualLayoutMarker.KEY, SlateDbManualLayoutMarker.encode(layout)));
                await(db.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE)));
                await(admin.createDetachedCheckpoint(new CheckpointOptions(null, null, "flink-cp-" + id)));
            }
        } finally {
            await(db.shutdown());
            db.close();
            admin.close();
        }
    }
}
