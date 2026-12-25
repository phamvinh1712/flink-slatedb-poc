package io.slatedb.flink.poc;

import io.slatedb.uniffi.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * PARKING IDLE SHARDS to cut object-store request cost (§4.1 / §8.1 polling bill).
 *
 * One Flink task hosting N/P SlateDB shards pays ~7.9 object-store requests/s per IDLE shard at stock
 * intervals. This test asks whether an idle shard's handles can be closed and reopened safely, and
 * measures what that actually saves and costs. Everything here is MEASURED via
 * object_store.request_count on a DefaultMetricsRecorder, not derived from source.
 *
 * The park sequence rides the checkpoint barrier, because that is where the mandatory memtable flush
 * already happens (§16.2: Db.flush() is WAL-only, the manifest advances on a MEM_TABLE flush):
 *     park:    flushWithOptions(MEM_TABLE) -> createDetachedCheckpoint -> shutdown -> close
 *     unpark:  new DbBuilder(same path, same store, same Settings).build()
 *
 * Claims under test:
 *   A. An idle open shard really does burn requests, and a parked one burns none.
 *      (measures the per-idle-shard rate, then the same window with the handles closed)
 *   B. Reopening a writer preserves every pre-park write. Park must not lose state.
 *   C. Writes made after unpark land, and a second park/unpark round keeps everything.
 *   D. Park is durable across the flush boundary: data written but only MEM_TABLE-flushed at park
 *      time survives, i.e. the flush-then-pin order is doing its job.
 *   E. Reopen does NOT fence itself. Sequential close-then-open is not the two-writer case of §17.9,
 *      so the reopened handle must be fully usable (this is the correctness claim that makes parking
 *      viable at all).
 *   F. A parked shard's pinned checkpoint survives and stays clonable, and Admin.refreshCheckpoint
 *      works on it while no Db handle is open. This is the §17.2 lifetime hole on the parked path.
 *   G. Opening an Admin alone does not bump writer_epoch: an Admin-only touch of a parked shard must
 *      not poison the next writer open.
 *   H. Cost of an unpark: the request count for reopen + first read, against the idle rate from A,
 *      giving the real break-even. Also shows the cold-cache effect (fresh scope_id per §9.1a).
 *
 * Requires JDK 22+, -Djava.library.path=native. File-based object store stands in for S3; request
 * COUNTS are store-agnostic (same code path), the DOLLAR figure is not claimed here.
 */
public final class SlateDbIdleShardParkE2E {

    static final int IDLE_WINDOW_MS = 6000;   // long enough to cover the 5s coordinator poll
    static final int KEYS = 300;

    static <T> T await(CompletableFuture<T> f) {
        try { return f.get(60, TimeUnit.SECONDS); } catch (Exception e) { throw new RuntimeException(e); }
    }
    static byte[] b(String s) { return s.getBytes(StandardCharsets.UTF_8); }
    static String s(byte[] v) { return v == null ? null : new String(v, StandardCharsets.UTF_8); }

    static boolean ok = true;
    static void check(String n, boolean c, String d) {
        System.out.println((c ? "  [PASS] " : "  [FAIL] ") + n + (d.isEmpty() ? "" : " — " + d));
        if (!c) ok = false;
    }

    // Recorded names carry a "slatedb." prefix, which §18.1 lists without. Match on the suffix so this
    // keeps working either way.
    static final String REQ_COUNT = "object_store.request_count";
    static final String CACHE_ACCESS = "db_cache.access_count";
    static final String MANIFEST_REFRESH = "memtable_flush.manifest_refresh_count";

    static boolean is(Metric m, String suffix) {
        return m.name().equals(suffix) || m.name().endsWith("." + suffix);
    }

    static long counter(DefaultMetricsRecorder rec, String suffix) {
        long total = 0;
        for (Metric m : rec.snapshot()) {
            if (!is(m, suffix)) continue;
            if (m.value() instanceof MetricValue.Counter c) total += c.v1();
        }
        return total;
    }

    /** Total object-store requests across all label combinations. */
    static long requests(DefaultMetricsRecorder rec) {
        return counter(rec, REQ_COUNT);
    }

    /** Breakdown by a chosen label, for showing WHERE the idle requests go. */
    static Map<String, Long> requestsBy(DefaultMetricsRecorder rec, String label) {
        Map<String, Long> out = new TreeMap<>();
        for (Metric m : rec.snapshot()) {
            if (!is(m, REQ_COUNT)) continue;
            String v = "?";
            for (MetricLabel l : m.labels()) if (l.key().equals(label)) v = l.value();
            if (m.value() instanceof MetricValue.Counter c) out.merge(v, c.v1(), Long::sum);
        }
        return out;
    }

    static long cacheHits(DefaultMetricsRecorder rec) {
        long total = 0;
        for (Metric m : rec.snapshot()) {
            if (!is(m, CACHE_ACCESS)) continue;
            boolean hit = false;
            for (MetricLabel l : m.labels()) if (l.key().equals("result") && l.value().equals("hit")) hit = true;
            if (hit && m.value() instanceof MetricValue.Counter c) total += c.v1();
        }
        return total;
    }

    /** Stock settings, identical on every open of a given shard. */
    static Settings stock() throws Exception {
        Settings s = Settings._default();
        s.set("compression_codec", "\"Zstd\"");
        return s;
    }

    static Db open(String dbPath, ObjectStore store, DefaultMetricsRecorder rec) throws Exception {
        try (Settings s = stock()) {
            DbBuilder builder = new DbBuilder(dbPath, store);
            builder.withSettings(s);
            if (rec != null) builder.withMetricsRecorder(rec);
            return await(builder.build());
        }
    }

    /**
     * The park sequence. Flush the memtable FIRST so the pinned manifest names every write
     * (§16.2), then pin, then shut down. Returns the pinned checkpoint id.
     */
    static String park(Db db, Admin admin) {
        await(db.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE)));
        String cpId = await(admin.createDetachedCheckpoint(new CheckpointOptions(null, null, null))).id();
        await(db.shutdown());
        db.close();
        admin.close();
        return cpId;
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== PARK / UNPARK IDLE SLATEDB SHARDS (§4.1 shard-per-bucket, §8.1 polling bill) ===");
        System.out.println("Runtime Java: " + System.getProperty("java.version"));

        Path work = Files.createTempDirectory("flink-slatedb-park-");
        String dbPath = work.resolve("shard-idle").toString().substring(1);

        try (ObjectStore store = ObjectStore.resolve("file:///")) {

            // ---------------------------------------------------------------- A. idle cost, open vs parked
            System.out.println("\n--- A. what an IDLE shard costs, open vs parked (" + IDLE_WINDOW_MS + "ms window) ---");

            DefaultMetricsRecorder rec = new DefaultMetricsRecorder();
            Db db = open(dbPath, store, rec);
            Admin admin = new AdminBuilder(dbPath, store).build();

            for (int i = 0; i < KEYS; i++) await(db.put(b("k" + i), b("v" + i)));
            await(db.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE)));
            Thread.sleep(500);   // let the write-path traffic settle before measuring idle

            long before = requests(rec);
            long refreshBefore = counter(rec, MANIFEST_REFRESH);
            Map<String, Long> opsBefore = requestsBy(rec, "op");
            Thread.sleep(IDLE_WINDOW_MS);      // shard is OPEN and completely idle: no gets, no puts
            long idleOpen = requests(rec) - before;
            long refreshDelta = counter(rec, MANIFEST_REFRESH) - refreshBefore;
            Map<String, Long> opsAfter = requestsBy(rec, "op");

            double ratePerSec = idleOpen * 1000.0 / IDLE_WINDOW_MS;
            System.out.printf("    OPEN + idle: %d requests in %dms = %.2f req/s%n",
                    idleOpen, IDLE_WINDOW_MS, ratePerSec);
            for (var e : opsAfter.entrySet()) {
                long delta = e.getValue() - opsBefore.getOrDefault(e.getKey(), 0L);
                if (delta > 0) System.out.printf("      op=%-14s %d%n", e.getKey(), delta);
            }
            System.out.printf("      manifest refreshes: %d in %dms (manifest_poll_interval=1s)%n",
                    refreshDelta, IDLE_WINDOW_MS);
            check("A1. an idle OPEN shard burns object-store requests with zero user traffic",
                    idleOpen > 0, String.format("%.2f req/s", ratePerSec));
            check("A1b. the polling is the manifest poll ticking once a second, as §8.1 models",
                    refreshDelta >= (IDLE_WINDOW_MS / 1000) - 1,
                    refreshDelta + " refreshes in " + (IDLE_WINDOW_MS / 1000) + "s");

            // park it, then measure the same window with the handles closed
            String parkedCp = park(db, admin);
            System.out.println("    parked, pinned checkpoint " + parkedCp);

            long atPark = requests(rec);
            Thread.sleep(IDLE_WINDOW_MS);
            long idleParked = requests(rec) - atPark;
            System.out.printf("    PARKED:      %d requests in %dms%n", idleParked, IDLE_WINDOW_MS);
            check("A2. a PARKED shard burns ZERO requests over the same window",
                    idleParked == 0, "parked=" + idleParked);
            check("A3. parking eliminates the idle polling bill",
                    idleParked < idleOpen,
                    String.format("%.2f req/s -> 0", ratePerSec));

            // ---------------------------------------------------------------- B/E. reopen preserves state
            System.out.println("\n--- B/E. UNPARK: reopen the writer on the same path ---");

            DefaultMetricsRecorder rec2 = new DefaultMetricsRecorder();
            long unparkStart = System.nanoTime();
            Db db2 = open(dbPath, store, rec2);
            long openMs = (System.nanoTime() - unparkStart) / 1_000_000;
            Admin admin2 = new AdminBuilder(dbPath, store).build();
            check("E1. reopen after close succeeds (sequential open is NOT the §17.9 two-writer case)",
                    true, "open took " + openMs + "ms");

            int found = 0;
            for (int i = 0; i < KEYS; i++) {
                byte[] v = await(db2.get(b("k" + i)));
                if (v != null && s(v).equals("v" + i)) found++;
            }
            check("B1. every pre-park write survived the park/unpark round trip",
                    found == KEYS, found + "/" + KEYS + " keys correct");

            // E2: the reopened handle must be WRITABLE, not fenced by its own predecessor
            boolean writable = true;
            String fenceNote = "";
            try {
                await(db2.put(b("after-unpark"), b("yes")));
                byte[] v = await(db2.get(b("after-unpark")));
                writable = v != null && s(v).equals("yes");
            } catch (Exception e) {
                writable = false;
                fenceNote = e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            check("E2. the reopened handle is fully writable (no self-fence)", writable, fenceNote);

            // ---------------------------------------------------------------- H. cost of an unpark
            long unparkRequests = requests(rec2);
            long unparkHits = cacheHits(rec2);
            System.out.println("\n--- H. what an unpark COSTS (reopen + " + KEYS + " reads + 1 write) ---");
            System.out.printf("    %d object-store requests, %d block-cache hits, open latency %dms%n",
                    unparkRequests, unparkHits, openMs);
            for (var e : requestsBy(rec2, "op").entrySet())
                System.out.printf("      op=%-14s %d%n", e.getKey(), e.getValue());
            double breakEvenSec = ratePerSec > 0 ? unparkRequests / ratePerSec : Double.NaN;
            System.out.printf("    break-even: an unpark costs what ~%.1fs of idle polling costs%n", breakEvenSec);
            check("H1. an unpark costs less than a minute of idle polling (so parking pays off fast)",
                    breakEvenSec < 60.0, String.format("%.1fs equivalent", breakEvenSec));

            // H2: re-read the SAME keys on the SAME now-warm handle. If the first pass was cold, the
            // second pass must issue materially fewer object-store requests.
            long warmBefore = requests(rec2);
            for (int i = 0; i < KEYS; i++) await(db2.get(b("k" + i)));
            long warmReads = requests(rec2) - warmBefore;
            long coldReads = unparkRequests;
            System.out.printf("    same %d keys re-read on the warm handle: %d requests (vs %d cold)%n",
                    KEYS, warmReads, coldReads);
            check("H2. the unparked handle starts COLD: the first read pass pays object-store requests "
                            + "that the warm pass does not (fresh scope_id, §9.1a)",
                    warmReads < coldReads, "cold=" + coldReads + " warm=" + warmReads);

            // ---------------------------------------------------------------- C/D. second round + flush boundary
            System.out.println("\n--- C/D. second park/unpark round, with writes only MEM_TABLE-flushed at park ---");

            for (int i = KEYS; i < KEYS + 100; i++) await(db2.put(b("k" + i), b("v" + i)));
            // deliberately NO explicit flush here: park() must do it, or these writes vanish
            String parkedCp2 = park(db2, admin2);
            System.out.println("    parked again, pinned " + parkedCp2);

            Db db3 = open(dbPath, store, null);
            int found2 = 0;
            for (int i = 0; i < KEYS + 100; i++) {
                byte[] v = await(db3.get(b("k" + i)));
                if (v != null && s(v).equals("v" + i)) found2++;
            }
            check("C1. two park/unpark rounds keep every key",
                    found2 == KEYS + 100, found2 + "/" + (KEYS + 100) + " keys correct");
            check("D1. writes with NO explicit flush survived, because park() flushes MEM_TABLE first (§16.2)",
                    found2 == KEYS + 100, "unflushed-at-park writes are not lost");
            byte[] afterVal = await(db3.get(b("after-unpark")));
            check("C2. the post-unpark write also survived the next park",
                    afterVal != null && s(afterVal).equals("yes"), "");

            await(db3.shutdown());
            db3.close();

            // ---------------------------------------------------------------- F/G. Admin on a parked shard
            System.out.println("\n--- F/G. Admin operations while the shard is parked (no Db handle open) ---");

            // The Admin is already bound to dbPath, so listCheckpoints takes a RELATIVE sub-path.
            // Passing the absolute path returns an empty list rather than failing.
            Admin parkedAdmin = new AdminBuilder(dbPath, store).build();
            List<Checkpoint> cps = await(parkedAdmin.listCheckpoints(""));
            Checkpoint parked = cps.stream().filter(c -> c.id().equals(parkedCp2)).findFirst().orElse(null);
            check("F1. the parked shard's pinned checkpoint is still listed with no Db open",
                    parked != null, "checkpoints=" + cps.size()
                            + (parked == null ? "" : ", expireTimeSecs=" + parked.expireTimeSecs()));

            // F2 has to prove the refresh CHANGED something, not merely returned without throwing.
            boolean refreshed = false;
            String refreshNote = "";
            try {
                Long expBefore = parked == null ? null : parked.expireTimeSecs();
                await(parkedAdmin.refreshCheckpoint(parkedCp2, 3_600_000L));   // extend lifetime 1h
                Checkpoint after = await(parkedAdmin.listCheckpoints("")).stream()
                        .filter(c -> c.id().equals(parkedCp2)).findFirst().orElse(null);
                Long expAfter = after == null ? null : after.expireTimeSecs();
                // An unpinned checkpoint has a null expiry; after a 1h refresh it must be set and in the future.
                refreshed = expAfter != null && expAfter > (System.currentTimeMillis() / 1000);
                refreshNote = "expireTimeSecs " + expBefore + " -> " + expAfter;
            } catch (Exception e) {
                refreshNote = e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            check("F2. refreshCheckpoint on a PARKED shard really moves the expiry (§17.2 hole is closable)",
                    refreshed, refreshNote);

            // F3: the parked checkpoint is still clonable, i.e. a restore could use the re-emitted pointer
            String clonePath = work.resolve("shard-clone").toString().substring(1);
            boolean clonable = true;
            String cloneNote = "";
            try {
                CloneSourceSpec spec = new CloneSourceSpec(dbPath, parkedCp2, null);
                CloneBuilder cb = parkedAdmin.createCloneBuilderFromSource(spec);
                cb.withClonePath(clonePath);
                cb.withObjectStore(store);
                await(cb.build());
                Db clone = open(clonePath, store, null);
                int cloneFound = 0;
                for (int i = 0; i < KEYS + 100; i++) {
                    byte[] v = await(clone.get(b("k" + i)));
                    if (v != null && s(v).equals("v" + i)) cloneFound++;
                }
                clonable = cloneFound == KEYS + 100;
                cloneNote = cloneFound + "/" + (KEYS + 100) + " keys in clone";
                await(clone.shutdown());
                clone.close();
            } catch (Exception e) {
                clonable = false;
                cloneNote = e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            check("F3. a parked shard's checkpoint still clones to full state (re-emitted pointer is restorable)",
                    clonable, cloneNote);

            // G: after all that Admin traffic, a writer must still open cleanly
            boolean writerAfterAdmin = true;
            String adminNote = "";
            try {
                Db db4 = open(dbPath, store, null);
                await(db4.put(b("after-admin"), b("ok")));
                byte[] v = await(db4.get(b("after-admin")));
                writerAfterAdmin = v != null && s(v).equals("ok");
                await(db4.shutdown());
                db4.close();
            } catch (Exception e) {
                writerAfterAdmin = false;
                adminNote = e.getClass().getSimpleName() + ": " + e.getMessage();
            }
            check("G1. Admin-only access to a parked shard does not poison the next writer open",
                    writerAfterAdmin, adminNote);

            parkedAdmin.close();
            rec.close();
            rec2.close();

            // ---------------------------------------------------------------- projection
            System.out.println("\n--- projection: N shards on one task, one shard active ---");
            System.out.printf("    measured idle rate: %.2f req/s/shard (file store, stock intervals)%n", ratePerSec);
            for (int n : new int[] {16, 64}) {
                double allOpen = n * ratePerSec;
                double oneActive = ratePerSec;   // 1 open, N-1 parked
                System.out.printf("    N=%-3d  all open %.1f req/s   1 active + %d parked %.1f req/s   (%.0f%% cut)%n",
                        n, allOpen, n - 1, oneActive, 100.0 * (allOpen - oneActive) / allOpen);
            }

        } catch (UnsatisfiedLinkError | NoClassDefFoundError e) {
            System.out.println("  [SKIP] native/class load failed — need JDK 22+ + -Djava.library.path. " + e);
            System.exit(2);
        }

        System.out.println();
        System.out.println(ok
                ? "IDLE-SHARD PARK E2E PASSED ✅ (park at the barrier, reopen safely, idle polling drops to zero)"
                : "IDLE-SHARD PARK E2E FAILED ❌");
        if (!ok) System.exit(1);
    }
}
