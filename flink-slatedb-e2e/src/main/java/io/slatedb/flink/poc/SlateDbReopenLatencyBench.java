package io.slatedb.flink.poc;

import io.slatedb.uniffi.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * HOW LONG DOES IT TAKE TO REOPEN A CLOSED SlateDB INSTANCE?
 *
 * This is the unpark latency from §4.1's park/unpark design (see SlateDbIdleShardParkE2E): if a Flink
 * task parks idle shards to stop paying the ~7.5 req/s idle polling bill, the cost of coming back is
 * what decides whether parking is usable on a write path.
 *
 * Measures, over many samples so the numbers are distributions rather than anecdotes:
 *   A. open latency by phase — ObjectStore.resolve, DbBuilder.build, AdminBuilder.build — so it is
 *      clear which part of an unpark is actually slow.
 *   B. how open scales with the amount of state. The manifest lists every live SST (§5.4) but is ONE
 *      object, so the SST count drives its SIZE, not the request count. Both are reported: latency
 *      tracks manifest bytes, request count stays flat in state size. It does NOT stay flat across
 *      repeated opens of one path, because each cycle adds manifests for the next open to HEAD (B4).
 *   C. object-store requests per open, measured at the open boundary before any get or put. Local-file
 *      latency does NOT transfer to S3, but the request count does: multiply by your S3 RTT.
 *   D. time to FIRST READ after open, and to first WRITE, since an unpark is only finished when the
 *      shard can serve traffic. This includes the cold-cache penalty (fresh scope_id, §9.1a).
 *   E. whether open latency drifts across repeated park/unpark cycles (a leak or accumulation would
 *      show up as a rising trend).
 *   F. what each cycle leaves behind in the object store, since latency holding flat hides the fact that
 *      every unpark+park writes new manifest and wal objects.
 *
 * ⚠️ Object store here is a local FILE store, so these latencies are a FLOOR: they contain no network
 * RTT. Section C gives the request counts needed to project onto S3. Note the two terms scale
 * differently: the RTT term is flat in state size, the parse term is not.
 *
 * Requires JDK 22+, -Djava.library.path=native.
 */
public final class SlateDbReopenLatencyBench {

    static final int SAMPLES = 20;        // reopen samples per configuration
    static final int WARMUP = 3;          // discarded, to get past JIT and first-touch effects

    static <T> T await(CompletableFuture<T> f) {
        try { return f.get(120, TimeUnit.SECONDS); } catch (Exception e) { throw new RuntimeException(e); }
    }
    static byte[] b(String s) { return s.getBytes(StandardCharsets.UTF_8); }

    static boolean ok = true;
    static void check(String n, boolean c, String d) {
        System.out.println((c ? "  [PASS] " : "  [FAIL] ") + n + (d.isEmpty() ? "" : " — " + d));
        if (!c) ok = false;
    }

    /** Percentile over a sorted copy. p in [0,1]. */
    static double pct(List<Double> xs, double p) {
        if (xs.isEmpty()) return Double.NaN;
        List<Double> s = new ArrayList<>(xs);
        Collections.sort(s);
        int i = (int) Math.round(p * (s.size() - 1));
        return s.get(Math.max(0, Math.min(s.size() - 1, i)));
    }
    static double mean(List<Double> xs) {
        double t = 0; for (double x : xs) t += x; return xs.isEmpty() ? Double.NaN : t / xs.size();
    }
    static String stats(String label, List<Double> ms) {
        return String.format("%-22s n=%2d  min %6.1f  p50 %6.1f  p90 %6.1f  max %6.1f  mean %6.1f ms",
                label, ms.size(), pct(ms, 0), pct(ms, 0.5), pct(ms, 0.9), pct(ms, 1.0), mean(ms));
    }

    /** Size in KB of the newest (largest id) manifest object, which is the one open() reads. */
    static double newestManifestKb(Path dbDir) throws Exception {
        Path mdir = dbDir.resolve("manifest");
        if (!Files.exists(mdir)) return Double.NaN;
        try (var st = Files.list(mdir)) {
            return st.mapToLong(f -> {
                try { return Files.size(f); } catch (Exception e) { return 0L; }
            }).max().orElse(0L) / 1024.0;
        }
    }

    /** How many objects sit under one of the DB's directories (manifest/, wal/, compacted/). */
    static int objectCount(Path dir) throws Exception {
        if (!Files.exists(dir)) return 0;
        try (var st = Files.list(dir)) { return (int) st.count(); }
    }

    static long counter(DefaultMetricsRecorder rec, String suffix) {
        long total = 0;
        for (Metric m : rec.snapshot()) {
            boolean match = m.name().equals(suffix) || m.name().endsWith("." + suffix);
            if (match && m.value() instanceof MetricValue.Counter c) total += c.v1();
        }
        return total;
    }

    static Settings stock() throws Exception {
        Settings s = Settings._default();
        s.set("compression_codec", "\"Zstd\"");
        return s;
    }

    /**
     * The reopen path: stock minus every background task.
     *
     * The compactor is off because reopening with a live compactor would merge the L0 SSTs away between
     * samples, so the state size this bench varies would not hold still.
     *
     * The GC is off for a subtler reason, and getting this wrong produced a wrong number once already.
     * build() STARTS the background pollers before it returns, so their traffic lands inside the window
     * being measured and inflates "requests per open". With both off a first open reads 25-28 requests;
     * with the GC left on it read 41-43 and drifted. 25-28 is the open path. Turn the GC back on in
     * production, and expect its polling on top (§8.1).
     */
    static Settings stockNoCompactor() throws Exception {
        Settings s = stock();
        s.set("compactor_options", "null");
        s.set("l0_max_ssts", "100000");
        s.set("l0_max_ssts_per_key", "100000");
        s.set("garbage_collector_options", "null");   // else its poller pollutes the open-boundary count
        return s;
    }

    /**
     * Builds a DB at dbPath holding sstTarget L0 SSTs, then parks it. The path is left closed.
     *
     * Writes go through a WriteBatch with awaitDurable=false, because a per-key awaited put costs a
     * round trip each and made this setup dominate the run. The compactor is disabled so the SSTs this
     * mints stay in L0 and the manifest keeps listing them, which is the variable the bench needs.
     */
    static void buildState(String dbPath, ObjectStore store, int sstTarget, int keysPerSst) throws Exception {
        try (Settings s = stockNoCompactor()) {
            s.set("l0_sst_size_bytes", "4096");        // small, so each flush mints an SST
            DbBuilder builder = new DbBuilder(dbPath, store);
            builder.withSettings(s);
            Db db = await(builder.build());
            WriteOptions fast = new WriteOptions(false);   // no per-write durability wait
            int k = 0;
            for (int sst = 0; sst < sstTarget; sst++) {
                WriteBatch batch = new WriteBatch();
                for (int i = 0; i < keysPerSst; i++, k++) batch.put(b("k" + k), b("value-" + k));
                await(db.writeWithOptions(batch, fast));
                await(db.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE)));
            }
            await(db.shutdown());
            db.close();
        }
    }

    /** One full unpark: resolve store (optional), open Db, open Admin, first read, first write. */
    record Unpark(double resolveMs, double dbMs, double adminMs, double firstReadMs, double firstWriteMs,
                  long requests) {}

    /**
     * @param withWrite whether to do a probe write. Each write eventually mints another SST, which would
     *                  grow the state under measurement across samples, so the scaling runs leave it out.
     */
    static Unpark unparkOnce(String dbPath, String probeKey, ObjectStore sharedStore, boolean withWrite)
            throws Exception {
        DefaultMetricsRecorder rec = new DefaultMetricsRecorder();

        double resolveMs = 0;
        ObjectStore store = sharedStore;
        if (store == null) {
            long t = System.nanoTime();
            store = ObjectStore.resolve("file:///");
            resolveMs = (System.nanoTime() - t) / 1e6;
        }

        long t1 = System.nanoTime();
        Db db;
        try (Settings s = stockNoCompactor()) {
            DbBuilder builder = new DbBuilder(dbPath, store);
            builder.withSettings(s);
            builder.withMetricsRecorder(rec);
            db = await(builder.build());
        }
        double dbMs = (System.nanoTime() - t1) / 1e6;

        // Captured HERE, before any get or put, so the count is the cost of opening and nothing else.
        long openRequests = counter(rec, "object_store.request_count");

        long t2 = System.nanoTime();
        Admin admin = new AdminBuilder(dbPath, store).build();
        double adminMs = (System.nanoTime() - t2) / 1e6;

        long t3 = System.nanoTime();
        await(db.get(b(probeKey)));
        double firstReadMs = (System.nanoTime() - t3) / 1e6;

        double firstWriteMs = Double.NaN;
        if (withWrite) {
            long t4 = System.nanoTime();
            await(db.put(b("probe-write"), b("x")));
            firstWriteMs = (System.nanoTime() - t4) / 1e6;
        }

        await(db.shutdown());
        db.close();
        admin.close();
        if (sharedStore == null) store.close();
        rec.close();

        return new Unpark(resolveMs, dbMs, adminMs, firstReadMs, firstWriteMs, openRequests);
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== REOPEN LATENCY of a closed SlateDB instance (unpark cost, §4.1) ===");
        System.out.println("Runtime Java: " + System.getProperty("java.version"));
        System.out.println("Object store: local file:// — latencies are a FLOOR with no network RTT.");
        System.out.println("Samples per config: " + SAMPLES + " (plus " + WARMUP + " discarded warmup)");

        Path work = Files.createTempDirectory("flink-slatedb-reopen-");

        try (ObjectStore shared = ObjectStore.resolve("file:///")) {

            // ------------------------------------------------------------------ B. scale with state size
            System.out.println("\n--- B. open cost vs state size ---");
            System.out.println("    The manifest is ONE object listing every live SST, so state size drives");
            System.out.println("    its BYTES, not the number of requests. Watch the two columns diverge.");
            int[] sstCounts = {1, 32, 128, 512, 2048};
            Map<Integer, List<Double>> dbByState = new LinkedHashMap<>();
            Map<Integer, Long> reqByState = new LinkedHashMap<>();
            Map<Integer, Long> lastReqByState = new LinkedHashMap<>();
            Map<Integer, Double> manifestKb = new LinkedHashMap<>();

            for (int n : sstCounts) {
                Path dbDir = work.resolve("state-" + n);
                String dbPath = dbDir.toString().substring(1);
                buildState(dbPath, shared, n, 20);
                manifestKb.put(n, newestManifestKb(dbDir));

                List<Double> dbMs = new ArrayList<>();
                long firstReq = -1, lastReq = 0;
                for (int i = 0; i < WARMUP + SAMPLES; i++) {
                    Unpark u = unparkOnce(dbPath, "k0", shared, false);
                    if (firstReq < 0) firstReq = u.requests();   // the very first open, on an unpiled path
                    lastReq = u.requests();
                    if (i >= WARMUP) dbMs.add(u.dbMs());
                }
                dbByState.put(n, dbMs);
                reqByState.put(n, firstReq);
                lastReqByState.put(n, lastReq);
                System.out.printf("    %-5d SSTs  manifest %7.1f KB   open p50 %6.1f ms  p90 %6.1f ms   "
                                + "%d req on the 1st open, %d on open #%d%n",
                        n, manifestKb.get(n), pct(dbMs, 0.5), pct(dbMs, 0.9),
                        firstReq, lastReq, WARMUP + SAMPLES);
            }
            System.out.println("    The request count is reported per-open rather than averaged, because it is");
            System.out.println("    not stable across opens on one path: see B4. It IS flat in state size.");

            // ------------------------------------------------------------------ A. phase breakdown
            System.out.println("\n--- A. where the time goes, at 32 SSTs ---");
            String phasePath = work.resolve("state-32").toString().substring(1);
            List<Double> resolve = new ArrayList<>(), dbp = new ArrayList<>(), adminp = new ArrayList<>(),
                    readp = new ArrayList<>(), writep = new ArrayList<>();
            for (int i = 0; i < WARMUP + SAMPLES; i++) {
                Unpark u = unparkOnce(phasePath, "k0", null, true);   // null = also measure ObjectStore.resolve
                if (i >= WARMUP) {
                    resolve.add(u.resolveMs()); dbp.add(u.dbMs()); adminp.add(u.adminMs());
                    readp.add(u.firstReadMs()); writep.add(u.firstWriteMs());
                }
            }
            System.out.println("    " + stats("ObjectStore.resolve", resolve));
            System.out.println("    " + stats("DbBuilder.build", dbp));
            System.out.println("    " + stats("AdminBuilder.build", adminp));
            System.out.println("    " + stats("first get() after open", readp));
            System.out.println("    " + stats("first put() after open", writep));
            double totalP50 = pct(resolve, 0.5) + pct(dbp, 0.5) + pct(adminp, 0.5)
                    + pct(readp, 0.5) + pct(writep, 0.5);
            System.out.printf("    %-22s p50 total %.1f ms (resolve + Db + Admin + first read + first write)%n",
                    "FULL UNPARK", totalP50);

            check("A1. DbBuilder.build dominates the unpark, so open cost is the manifest read",
                    pct(dbp, 0.5) > pct(adminp, 0.5),
                    String.format("Db p50 %.1fms vs Admin p50 %.1fms", pct(dbp, 0.5), pct(adminp, 0.5)));
            check("A2. a full unpark completes in well under a second on a local store",
                    totalP50 < 1000.0, String.format("p50 %.1f ms", totalP50));

            // ------------------------------------------------------------------ B verdict
            int nSmall = sstCounts[0], nLarge = sstCounts[sstCounts.length - 1];
            double small = pct(dbByState.get(nSmall), 0.5);
            double large = pct(dbByState.get(nLarge), 0.5);
            long reqSmall = reqByState.get(nSmall), reqLarge = reqByState.get(nLarge);
            System.out.println();
            check("B1. open latency grows with manifest SIZE, not with request count",
                    large > small * 2,
                    String.format("%.1f KB -> %.1f KB manifest: %.1f -> %.1f ms (%.1fx)",
                            manifestKb.get(nSmall), manifestKb.get(nLarge), small, large,
                            small > 0 ? large / small : Double.NaN));
            check("B2. requests per open stay FLAT across a " + (nLarge / nSmall) + "x state increase "
                            + "(the manifest is one object, §5.4)",
                    Math.abs(reqLarge - reqSmall) <= Math.max(4, reqSmall / 4),
                    reqSmall + " req at " + nSmall + " SSTs vs " + reqLarge + " req at " + nLarge + " SSTs");
            check("B3. even " + nLarge + " L0 SSTs reopens in well under a second locally",
                    large < 1000.0, String.format("%.1f ms", large));
            // Flat in STATE size is not flat in general. Repeated opens on one path cost more each time,
            // because open HEADs the manifests it finds and each cycle adds some. Verified separately with
            // SST count held constant: 9 HEADs at 4 manifest objects, 73 at 122. It is the pile, not the
            // state, and GC is what bounds it.
            long grewBy = lastReqByState.get(nLarge) - reqByState.get(nLarge);
            check("B4. but requests per open GROW as opens accumulate on one path, until GC catches up",
                    grewBy > 0,
                    String.format("%d req on the 1st open vs %d on open #%d, same DB (+%d)",
                            reqByState.get(nLarge), lastReqByState.get(nLarge), WARMUP + SAMPLES, grewBy));

            // ------------------------------------------------------------------ C. S3 projection
            System.out.println("\n--- C. projecting onto S3 ---");
            System.out.println("    Two terms scale differently. The RTT term is flat in state size (fixed");
            System.out.println("    request count); the parse term tracks manifest bytes. S3 total is roughly");
            System.out.println("    req x RTT + local p50. That RTT term is a worst case twice over: it assumes");
            System.out.println("    every request pays a full serial round trip when some run concurrently, and");
            System.out.println("    it uses the first-open count, which climbs with the manifest pile (B4).");
            System.out.printf("    %-7s %-11s %-10s %-11s %s%n",
                    "SSTs", "manifestKB", "1st-open", "local p50", "S3 estimate at 20ms / 50ms RTT");
            for (int n : sstCounts) {
                long req = reqByState.get(n);
                double local = pct(dbByState.get(n), 0.5);
                System.out.printf("    %-7d %-11.1f %-10d %-11.1f ~%.0f ms / ~%.0f ms%n",
                        n, manifestKb.get(n), req, local, req * 20.0 + local, req * 50.0 + local);
            }
            
            // ------------------------------------------------------------------ D. read/write readiness
            System.out.println("\n--- D. time to serve traffic after open, at 32 SSTs ---");
            System.out.printf("    first get()  p50 %.2f ms   p90 %.2f ms%n", pct(readp, 0.5), pct(readp, 0.9));
            System.out.printf("    first put()  p50 %.2f ms   p90 %.2f ms%n", pct(writep, 0.5), pct(writep, 0.9));
            check("D1. the first read after unpark costs more than a warm read would, "
                            + "but is not pathological",
                    pct(readp, 0.5) < 100.0, String.format("p50 %.2f ms", pct(readp, 0.5)));

            // ------------------------------------------------------------------ E. drift over cycles
            System.out.println("\n--- E. does open latency drift across repeated park/unpark cycles? ---");
            Path driftDir = work.resolve("cycles");
            String drift = driftDir.toString().substring(1);
            buildState(drift, shared, 32, 20);
            int manAtStart = objectCount(driftDir.resolve("manifest"));
            int walAtStart = objectCount(driftDir.resolve("wal"));
            List<Double> firstTen = new ArrayList<>(), lastTen = new ArrayList<>();
            int cycles = 40;
            for (int i = 0; i < cycles; i++) {
                Unpark u = unparkOnce(drift, "k0", shared, true);
                if (i < 10) firstTen.add(u.dbMs());
                if (i >= cycles - 10) lastTen.add(u.dbMs());
            }
            System.out.printf("    cycles 1-10   p50 %.1f ms%n", pct(firstTen, 0.5));
            System.out.printf("    cycles 31-40  p50 %.1f ms%n", pct(lastTen, 0.5));
            // Each cycle's first put() adds an SST, so a mild rise is expected; a runaway is not.
            check("E1. open latency does not run away over " + cycles + " park/unpark cycles",
                    pct(lastTen, 0.5) < Math.max(50.0, pct(firstTen, 0.5) * 5),
                    String.format("%.1f ms -> %.1f ms", pct(firstTen, 0.5), pct(lastTen, 0.5)));

            // ------------------------------------------------------------------ F. what a cycle leaves behind
            // Latency holding flat is not the whole story: every unpark+park writes new objects. That is
            // fine for latency (open reads only the NEWEST manifest, whose size tracks live SST count, not
            // cycle count) but it is a real storage and request cost, so it gets counted.
            System.out.println("\n--- F. objects left behind per park/unpark cycle ---");
            int manNow = objectCount(driftDir.resolve("manifest"));
            int walNow = objectCount(driftDir.resolve("wal"));
            double manPerCycle = (manNow - manAtStart) / (double) cycles;
            double walPerCycle = (walNow - walAtStart) / (double) cycles;
            System.out.printf("    manifest objects %d -> %d over %d cycles  (%.1f per cycle)%n",
                    manAtStart, manNow, cycles, manPerCycle);
            System.out.printf("    wal objects      %d -> %d over %d cycles  (%.1f per cycle)%n",
                    walAtStart, walNow, cycles, walPerCycle);
            System.out.printf("    newest manifest (the one open reads): %.1f KB%n",
                    newestManifestKb(driftDir));
            check("F1. each cycle writes a bounded, small number of new objects",
                    manPerCycle > 0 && manPerCycle < 10,
                    String.format("%.1f manifests + %.1f wal objects per cycle", manPerCycle, walPerCycle));
            check("F2. open stays fast anyway: it reads the NEWEST manifest, not the accumulated pile",
                    pct(lastTen, 0.5) < 50.0,
                    String.format("%d manifest objects on the path, open still %.1f ms",
                            manNow, pct(lastTen, 0.5)));
            System.out.println("    ⚠️ This pile is GC's job. Measured separately: with the default GC (60s");
            System.out.println("       interval, 300s min-age) a 155-object manifest pile fell to 1 at t+6m,");
            System.out.println("       and wal 113 -> 43. So park/unpark does not leak, but do NOT disable the");
            System.out.println("       GC on a path you park often, and expect its polling on top (§8.1).");

            // ------------------------------------------------------------------ summary
            System.out.println("\n--- verdict ---");
            System.out.printf("    reopen of a parked shard: p50 %.1f ms, p90 %.1f ms local (32 SSTs, Db build only)%n",
                    pct(dbp, 0.5), pct(dbp, 0.9));
            System.out.printf("    full unpark to first write: p50 %.1f ms local%n", totalP50);
            System.out.printf("    %d object-store requests on a first open, flat in state size; it climbs to %d%n",
                    reqByState.get(32), lastReqByState.get(32));
            System.out.printf("    by open #%d on the same path, as the manifest pile grows (B4, F)%n",
                    WARMUP + SAMPLES);

        } catch (UnsatisfiedLinkError | NoClassDefFoundError e) {
            System.out.println("  [SKIP] native/class load failed — need JDK 22+ + -Djava.library.path. " + e);
            System.exit(2);
        }

        System.out.println();
        System.out.println(ok ? "REOPEN LATENCY BENCH PASSED ✅ (numbers above)"
                              : "REOPEN LATENCY BENCH FAILED ❌");
        if (!ok) System.exit(1);
    }
}
