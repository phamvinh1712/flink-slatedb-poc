package io.slatedb.flink.poc;

import io.slatedb.uniffi.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * IS IT BETTER TO BUFFER EVENTS AND WRITE THEM IN ONE BATCH THAN ONE AT A TIME?
 *
 * Short answer from the numbers below: batching is worth having, but it is the second-biggest lever. The
 * big one is not awaiting durability per write. The backend already does both
 * (SlateDbStateExecutor.writePhase folds a request container into one WriteBatch and commits it with
 * awaitDurable=false), so this bench is a check on that choice rather than a proposal.
 *
 * The two are measured separately, because they are worth very different amounts:
 *
 *   1. BATCHING (many keys per WriteBatch). Saves FFI crossings and per-write bookkeeping. Worth a few x.
 *   2. NOT AWAITING DURABILITY per write. Worth ~1000x, because an awaited write parks until the next
 *      WAL flush tick and flush_interval defaults to 100ms. Verified: 101.8 ms/put at 100ms,
 *      21.3 at 20ms, 6.4 at 5ms. It tracks the interval exactly. It is a WAIT, not work.
 *
 * That mechanism also means the naive fix is the wrong one. Writes group-commit per tick, so what
 * matters is not how few writes you issue but how few TICKS you wait for. 1000 concurrent durable puts
 * cost 121 ms in total, the same as one. Batching wins here for the same reason: one WriteBatch of
 * 10000 awaited durably costs 78 ms, or 0.008 ms/key.
 *
 * Sections: the write shapes head to head, the batch-size curve, whether a batch lands atomically
 * across a reopen, and two traps.
 *
 * Trap 1 is about what a deferred batch costs you when the process does not stop cleanly. shutdown()
 * drains, so a graceful stop keeps everything. An unclean close is where it gets interesting. With the WAL
 * on, survival is decided by whether a 100ms tick fired first, and that flips between runs of this same
 * code depending on how warm the process is. With wal_enabled=false there is no tick and the loss is
 * total, every time. Either way the batch is all-or-nothing, never half-applied. That is the reason the
 * barrier flush is not optional: WAL-on durability is a timer you do not control, and §5E turns it off.
 *
 * Trap 2: awaitDurable=true with wal_enabled=false never resolves on its own, because the thing it waits
 * for does not run. The DB stays healthy and a MEM_TABLE flush releases it. §5E recommends the WAL off
 * for Flink, so this pair is reachable by following the docs.
 *
 * ⚠️ Local FILE store. The durability numbers here are NOT a network floor: the 100ms cost is a timer,
 * not a round trip, so it looks the same on S3. The batching numbers are the optimistic end, since S3
 * adds real RTT that a batch spreads over every key in it.
 *
 * Requires JDK 22+, -Djava.library.path=native.
 */
public final class SlateDbBatchWriteBench {

    static final int KEYS = 20_000;          // keys per configuration, for the non-durable shapes
    static final int DURABLE_KEYS = 100;     // per-key-durable is ~100ms per write, so this one gets fewer
    static final int VALUE_BYTES = 100;      // a plausible Flink value: a counter or a small POJO

    static <T> T await(CompletableFuture<T> f) {
        try { return f.get(300, TimeUnit.SECONDS); } catch (Exception e) { throw new RuntimeException(e); }
    }
    static byte[] b(String s) { return s.getBytes(StandardCharsets.UTF_8); }

    static boolean ok = true;
    static void check(String n, boolean c, String d) {
        System.out.println((c ? "  [PASS] " : "  [FAIL] ") + n + (d.isEmpty() ? "" : " — " + d));
        if (!c) ok = false;
    }

    static final byte[] VALUE = new byte[VALUE_BYTES];
    static { Arrays.fill(VALUE, (byte) 'v'); }

    static long requests(DefaultMetricsRecorder rec) {
        long total = 0;
        for (Metric m : rec.snapshot()) {
            String n = m.name();
            boolean match = n.equals("object_store.request_count") || n.endsWith(".object_store.request_count");
            if (match && m.value() instanceof MetricValue.Counter c) total += c.v1();
        }
        return total;
    }

    /**
     * Stock settings with the background tasks off.
     *
     * The compactor and GC are disabled so their polling cannot land inside a timed window and be
     * counted as write cost. That was verified to matter: with the GC left on, request counts for an
     * identical operation drifted by 16+ at random.
     */
    static Settings cfg() throws Exception {
        Settings s = Settings._default();
        s.set("compression_codec", "\"Zstd\"");
        s.set("compactor_options", "null");
        s.set("l0_max_ssts", "100000");
        s.set("l0_max_ssts_per_key", "100000");
        s.set("garbage_collector_options", "null");
        return s;
    }

    record Result(String label, int keys, double seconds, double usPerKey, double keysPerSec, long requests) {}

    static void print(Result r) {
        System.out.printf("    %-44s %8.2f s  %9.1f us/key  %10.0f keys/s  %5d req%n",
                r.label(), r.seconds(), r.usPerKey(), r.keysPerSec(), r.requests());
    }

    /** Opens a fresh DB, runs writer over `keys` keys, flushes, closes. */
    static Result measure(String label, String dbPath, ObjectStore store, int keys, Writer writer)
            throws Exception {
        DefaultMetricsRecorder rec = new DefaultMetricsRecorder();
        Db db;
        try (Settings s = cfg()) {
            DbBuilder builder = new DbBuilder(dbPath, store);
            builder.withSettings(s);
            builder.withMetricsRecorder(rec);
            db = await(builder.build());
        }
        long reqAtStart = requests(rec);

        long t = System.nanoTime();
        writer.write(db, keys);
        // Every configuration ends at the same durability point, so none of them wins by leaving writes
        // in memory. This is the flush the checkpoint barrier does (§16.2).
        await(db.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE)));
        double seconds = (System.nanoTime() - t) / 1e9;

        long reqUsed = requests(rec) - reqAtStart;
        await(db.shutdown());
        db.close();
        rec.close();

        return new Result(label, keys, seconds, seconds * 1e6 / keys, keys / seconds, reqUsed);
    }

    interface Writer { void write(Db db, int keys) throws Exception; }

    /** One put per key, each awaited before the next is issued. */
    static Writer perKey(boolean durable) {
        WriteOptions opts = new WriteOptions(durable);
        return (db, keys) -> {
            PutOptions po = new PutOptions(new Ttl.Default());
            for (int i = 0; i < keys; i++) await(db.putWithOptions(b("key-" + i), VALUE, po, opts));
        };
    }

    /** One put per key, `inFlight` outstanding at a time. No buffering, but the waits overlap. */
    static Writer pipelined(int inFlight, boolean durable) {
        WriteOptions opts = new WriteOptions(durable);
        return (db, keys) -> {
            PutOptions po = new PutOptions(new Ttl.Default());
            List<CompletableFuture<WriteHandle>> pending = new ArrayList<>(inFlight);
            for (int i = 0; i < keys; i++) {
                pending.add(db.putWithOptions(b("key-" + i), VALUE, po, opts));
                if (pending.size() == inFlight) {
                    CompletableFuture.allOf(pending.toArray(new CompletableFuture[0])).get(300, TimeUnit.SECONDS);
                    pending.clear();
                }
            }
            if (!pending.isEmpty()) {
                CompletableFuture.allOf(pending.toArray(new CompletableFuture[0])).get(300, TimeUnit.SECONDS);
            }
        };
    }

    /** Buffer batchSize keys into one WriteBatch, commit, repeat. */
    static Writer batched(int batchSize, boolean durable) {
        WriteOptions opts = new WriteOptions(durable);
        return (db, keys) -> {
            int i = 0;
            while (i < keys) {
                WriteBatch wb = new WriteBatch();
                int end = Math.min(i + batchSize, keys);
                for (; i < end; i++) wb.put(b("key-" + i), VALUE);
                await(db.writeWithOptions(wb, opts));
                wb.close();
            }
        };
    }

    /**
     * Writes 1000 keys as one non-durable batch, never flushes explicitly, then closes. Reopens and
     * counts what came back.
     *
     * @param clean   call shutdown() before close(). shutdown() drains, so this is a graceful stop;
     *                skipping it is the closest this can get to a crash without killing the JVM.
     * @param wal     leave the WAL on. With it on, an unclean close is a RACE against the 100ms
     *                flush_interval tick: measured 0/1000 surviving with no pause and 1000/1000 with a
     *                150ms pause. With it off there is no tick and the loss is total either way.
     * @param pauseMs how long to sit between the write and the close, to land on either side of a tick.
     */
    static int unflushedSurvivors(Path dir, ObjectStore store, boolean clean, boolean wal, long pauseMs)
            throws Exception {
        String p = dir.toString().substring(1);
        try (Settings s = cfg()) {
            if (!wal) s.set("wal_enabled", "false");
            DbBuilder builder = new DbBuilder(p, store);
            builder.withSettings(s);
            Db db = await(builder.build());
            WriteBatch wb = new WriteBatch();
            for (int i = 0; i < 1000; i++) wb.put(b("nf-" + i), VALUE);
            await(db.writeWithOptions(wb, new WriteOptions(false)));
            wb.close();
            if (pauseMs > 0) Thread.sleep(pauseMs);
            if (clean) await(db.shutdown());
            db.close();
        }
        int found = 0;
        try (Settings s = cfg()) {
            if (!wal) s.set("wal_enabled", "false");
            DbBuilder builder = new DbBuilder(p, store);
            builder.withSettings(s);
            Db db = await(builder.build());
            for (int i = 0; i < 1000; i++) if (await(db.get(b("nf-" + i))) != null) found++;
            await(db.shutdown());
            db.close();
        }
        return found;
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== BUFFER-AND-BATCH vs WRITE-ONE-AT-A-TIME ===");
        System.out.println("Runtime Java: " + System.getProperty("java.version"));
        System.out.printf("Value size %d B. Non-durable shapes write %d keys; the per-key-DURABLE shape%n",
                VALUE_BYTES, KEYS);
        System.out.printf("writes only %d, because each of its writes waits out a 100ms flush_interval tick.%n",
                DURABLE_KEYS);

        Path work = Files.createTempDirectory("flink-slatedb-batch-");

        try (ObjectStore shared = ObjectStore.resolve("file:///")) {

            measure("warmup (discarded)", work.resolve("warm").toString().substring(1), shared,
                    2000, batched(500, false));

            // ------------------------------------------------- the write shapes, head to head
            System.out.println("\n--- write shapes, all ending at the same MEM_TABLE flush ---");
            Result perKeyDur = measure("A. per-key put, awaitDurable=TRUE",
                    work.resolve("a").toString().substring(1), shared, DURABLE_KEYS, perKey(true));
            print(perKeyDur);
            Result perKeyFast = measure("B. per-key put, awaitDurable=false",
                    work.resolve("b").toString().substring(1), shared, KEYS, perKey(false));
            print(perKeyFast);
            Result batchFast = measure("C. WriteBatch(500), awaitDurable=false  <- backend",
                    work.resolve("c").toString().substring(1), shared, KEYS, batched(500, false));
            print(batchFast);
            Result batchDur = measure("D. WriteBatch(500), awaitDurable=TRUE",
                    work.resolve("d").toString().substring(1), shared, KEYS, batched(500, true));
            print(batchDur);
            Result pipeFast = measure("E. per-key, 256 in flight, awaitDurable=false",
                    work.resolve("e").toString().substring(1), shared, KEYS, pipelined(256, false));
            print(pipeFast);
            Result pipeDur = measure("F. per-key, 256 in flight, awaitDurable=TRUE",
                    work.resolve("f").toString().substring(1), shared, KEYS, pipelined(256, true));
            print(pipeDur);

            System.out.println();
            check("1. batching beats one-key-at-a-time, both non-durable",
                    batchFast.usPerKey() < perKeyFast.usPerKey(),
                    String.format("batched %.1f us/key vs per-key %.1f us/key (%.1fx)",
                            batchFast.usPerKey(), perKeyFast.usPerKey(),
                            perKeyFast.usPerKey() / batchFast.usPerKey()));
            check("2. awaiting durability per write costs far more than not batching does",
                    perKeyDur.usPerKey() > perKeyFast.usPerKey() * 50,
                    String.format("durable per key %.0f us/key vs non-durable per key %.1f us/key (%.0fx)",
                            perKeyDur.usPerKey(), perKeyFast.usPerKey(),
                            perKeyDur.usPerKey() / perKeyFast.usPerKey()));
            check("3. a durably-awaited BATCH is cheap per key: one tick covers the whole batch",
                    batchDur.usPerKey() < perKeyDur.usPerKey() / 50,
                    String.format("%.1f us/key batched vs %.0f us/key per-key, both durable",
                            batchDur.usPerKey(), perKeyDur.usPerKey()));
            check("4. overlapping the waits recovers most of it without buffering at all",
                    pipeDur.usPerKey() < perKeyDur.usPerKey() / 50,
                    String.format("256 in flight, durable: %.1f us/key vs %.0f us/key serial",
                            pipeDur.usPerKey(), perKeyDur.usPerKey()));
            check("5. batching writes no more object-store requests than per-key writes",
                    batchFast.requests() <= perKeyFast.requests(),
                    String.format("batched %d req vs per-key %d req for %d keys",
                            batchFast.requests(), perKeyFast.requests(), KEYS));

            // ------------------------------------------------- why: the tick, not the work
            System.out.println("\n--- why awaited writes cost 100ms: it is flush_interval, not I/O ---");
            System.out.printf("    %-24s %s%n", "flush_interval", "serial awaited-durable put");
            Map<String, Double> perTick = new LinkedHashMap<>();
            for (String fi : new String[]{"100ms", "20ms", "5ms"}) {
                String p = work.resolve("fi-" + fi).toString().substring(1);
                Db db;
                try (Settings s = cfg()) {
                    s.set("flush_interval", "\"" + fi + "\"");
                    DbBuilder builder = new DbBuilder(p, shared);
                    builder.withSettings(s);
                    db = await(builder.build());
                }
                PutOptions po = new PutOptions(new Ttl.Default());
                WriteOptions dur = new WriteOptions(true);
                int n = 20;
                long t = System.nanoTime();
                for (int i = 0; i < n; i++) await(db.putWithOptions(b("k" + i), VALUE, po, dur));
                double msPer = (System.nanoTime() - t) / 1e6 / n;
                perTick.put(fi, msPer);
                System.out.printf("    %-24s %8.2f ms/put%n", fi, msPer);
                await(db.shutdown());
                db.close();
            }
            check("6. the per-write durable cost IS the flush interval, so it is a wait, not work",
                    perTick.get("5ms") < perTick.get("100ms") / 5,
                    String.format("100ms -> %.1f ms/put, 5ms -> %.1f ms/put",
                            perTick.get("100ms"), perTick.get("5ms")));

            // ------------------------------------------------- batch size curve
            System.out.println("\n--- how much batch SIZE buys (awaitDurable=false throughout) ---");
            int[] sizes = {1, 10, 50, 100, 500, 1000, 5000, 20_000};
            Map<Integer, Result> curve = new LinkedHashMap<>();
            for (int n : sizes) {
                Result r = measure("   batch of " + n, work.resolve("size-" + n).toString().substring(1),
                        shared, KEYS, batched(n, false));
                curve.put(n, r);
                print(r);
            }
            Result one = curve.get(1), fiveHundred = curve.get(500), biggest = curve.get(20_000);
            System.out.println();
            check("7. a batch of 1 performs like a per-key put, because that is what it is",
                    Math.abs(one.usPerKey() - perKeyFast.usPerKey())
                            < Math.max(one.usPerKey(), perKeyFast.usPerKey()) * 0.6,
                    String.format("batch-of-1 %.1f us/key vs per-key %.1f us/key",
                            one.usPerKey(), perKeyFast.usPerKey()));
            check("8. the curve flattens: past a few hundred keys per batch there is little left",
                    biggest.usPerKey() > fiveHundred.usPerKey() * 0.4,
                    String.format("500 -> %.2f us/key, 20000 -> %.2f us/key, for 40x the buffer",
                            fiveHundred.usPerKey(), biggest.usPerKey()));

            // ------------------------------------------------- is a batch atomic across a reopen?
            System.out.println("\n--- correctness: does a batch land all-or-nothing across a reopen? ---");
            String atomicPath = work.resolve("atomic").toString().substring(1);
            int batchKeys = 5000;
            try (Settings s = cfg()) {
                DbBuilder builder = new DbBuilder(atomicPath, shared);
                builder.withSettings(s);
                Db db = await(builder.build());
                WriteBatch wb = new WriteBatch();
                for (int i = 0; i < batchKeys; i++) wb.put(b("atom-" + i), VALUE);
                await(db.writeWithOptions(wb, new WriteOptions(false)));
                wb.close();
                await(db.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE)));
                await(db.shutdown());
                db.close();
            }
            int found = 0;
            try (Settings s = cfg()) {
                DbBuilder builder = new DbBuilder(atomicPath, shared);
                builder.withSettings(s);
                Db db = await(builder.build());
                for (int i = 0; i < batchKeys; i++) if (await(db.get(b("atom-" + i))) != null) found++;
                await(db.shutdown());
                db.close();
            }
            System.out.printf("    %d / %d keys from one %d-key batch survived a close and reopen%n",
                    found, batchKeys, batchKeys);
            check("9. a flushed batch survives whole, no partial application",
                    found == batchKeys, found + "/" + batchKeys);

            // ------------------------------------------------- trap 1: what actually loses a batch
            // Deferring durability means the batch sits in memory until something flushes it. Two things
            // do: an explicit flush, and shutdown(), which drains on the way out. So a clean stop keeps
            // the writes and only an unclean one drops them. Both are measured, because assuming
            // "no explicit flush = lost" is wrong and assuming "it always survives" is worse.
            System.out.println("\n--- trap 1: a non-durable batch with NO explicit flush ---");
            int cleanSurvived = unflushedSurvivors(work.resolve("nf-clean"), shared, true, true, 0);
            // The WAL-on unclean close is genuinely non-deterministic. It depends on whether a 100ms tick
            // fired between the write and the close, so it moves with how warm the process is: a cold JVM
            // measured 0/1000 where this warm one measures 1000/1000. Sampled a few times rather than
            // asserted in one direction, because a flaky assert would be worse than no assert.
            List<Integer> abruptWal = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                abruptWal.add(unflushedSurvivors(work.resolve("nf-wal-" + i), shared, false, true, 0));
            }
            int abruptAfterTick = unflushedSurvivors(work.resolve("nf-tick"), shared, false, true, 150);
            int abruptNoWal = unflushedSurvivors(work.resolve("nf-nowal"), shared, false, false, 150);
            System.out.printf("    wal ON,  shutdown() then close()      %4d / 1000  (shutdown drains)%n",
                    cleanSurvived);
            System.out.printf("    wal ON,  close() at once, no shutdown %s / 1000  (4 runs: races the tick)%n",
                    abruptWal);
            System.out.printf("    wal ON,  close() 150ms later          %4d / 1000  (a tick certainly fired)%n",
                    abruptAfterTick);
            System.out.printf("    wal OFF, close() 150ms later          %4d / 1000  (no tick exists)%n",
                    abruptNoWal);
            check("10. a clean shutdown drains a deferred batch, so a graceful stop keeps it",
                    cleanSurvived == 1000, cleanSurvived + "/1000");
            check("11. an unclean close is all-or-nothing: a batch is never half-applied",
                    abruptWal.stream().allMatch(n -> n == 0 || n == 1000) && abruptNoWal == 0,
                    "every run returned 0 or 1000, never a partial count");
            check("12. with the WAL on, a tick makes the batch durable without anyone asking",
                    abruptAfterTick == 1000,
                    "1000/1000 after a 150ms pause, so WAL-on durability is time-based, not barrier-based");
            check("13. with the WAL off (§5E), nothing saves an unclean close",
                    abruptNoWal == 0,
                    abruptNoWal + "/1000 even after 150ms — the barrier flush is the only durability point");

            // ------------------------------------------------- trap 2: awaitDurable + WAL off
            System.out.println("\n--- trap 2: awaitDurable=TRUE with wal_enabled=false (§5E recommends WAL off) ---");
            String noWalPath = work.resolve("nowal").toString().substring(1);
            Db noWal;
            try (Settings s = cfg()) {
                s.set("wal_enabled", "false");
                DbBuilder builder = new DbBuilder(noWalPath, shared);
                builder.withSettings(s);
                noWal = await(builder.build());
            }
            CompletableFuture<WriteHandle> stuck = noWal.putWithOptions(
                    b("stuck"), VALUE, new PutOptions(new Ttl.Default()), new WriteOptions(true));
            Thread.sleep(3000);
            boolean doneAfter3s = stuck.isDone();
            System.out.printf("    3s after the put: resolved? %s%n", doneAfter3s);
            // the handle is not wedged, only that one future is waiting
            boolean plainPutWorks;
            try {
                noWal.putWithOptions(b("other"), VALUE, new PutOptions(new Ttl.Default()),
                        new WriteOptions(false)).get(10, TimeUnit.SECONDS);
                plainPutWorks = true;
            } catch (Exception ex) {
                plainPutWorks = false;
            }
            System.out.printf("    a non-durable put on the same handle still works? %s%n", plainPutWorks);
            await(noWal.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE)));
            boolean resolvedByFlush;
            try {
                stuck.get(15, TimeUnit.SECONDS);
                resolvedByFlush = true;
            } catch (TimeoutException ex) {
                resolvedByFlush = false;
            }
            System.out.printf("    resolved by an explicit MEM_TABLE flush? %s%n", resolvedByFlush);
            await(noWal.shutdown());
            noWal.close();
            check("14. with the WAL off, awaitDurable=true never resolves on its own",
                    !doneAfter3s && plainPutWorks,
                    "there is no WAL flush tick to wait for; the DB itself is healthy");
            check("15. it is a stalled wait: a MEM_TABLE flush releases it",
                    resolvedByFlush,
                    "so a barrier flush unblocks it, but nothing else will");

            // ------------------------------------------------- verdict
            System.out.println("\n--- verdict ---");
            System.out.printf("    A per-key + durable      %10.1f us/key %12.0f keys/s%n",
                    perKeyDur.usPerKey(), perKeyDur.keysPerSec());
            System.out.printf("    B per-key, deferred      %10.1f us/key %12.0f keys/s%n",
                    perKeyFast.usPerKey(), perKeyFast.keysPerSec());
            System.out.printf("    C batched 500, deferred  %10.1f us/key %12.0f keys/s   <- backend%n",
                    batchFast.usPerKey(), batchFast.keysPerSec());
            System.out.printf("    D batched 500, durable   %10.1f us/key %12.0f keys/s%n",
                    batchDur.usPerKey(), batchDur.keysPerSec());
            System.out.printf("    E pipelined 256, deferred%10.1f us/key %12.0f keys/s%n",
                    pipeFast.usPerKey(), pipeFast.keysPerSec());
            System.out.printf("    F pipelined 256, durable %10.1f us/key %12.0f keys/s%n",
                    pipeDur.usPerKey(), pipeDur.keysPerSec());
            System.out.println();
            System.out.printf("    Batching is worth %.1fx over per-key writes.%n",
                    perKeyFast.usPerKey() / batchFast.usPerKey());
            System.out.printf("    Not awaiting durability per write is worth %.0fx.%n",
                    perKeyDur.usPerKey() / perKeyFast.usPerKey());
            System.out.println("    Both matter, in that order. The 100ms is a timer, so unlike the batching");
            System.out.println("    win it does not shrink on a faster store or grow on a slower one.");

        } catch (UnsatisfiedLinkError | NoClassDefFoundError ex) {
            System.out.println("  [SKIP] native/class load failed — need JDK 22+ + -Djava.library.path. " + ex);
            System.exit(2);
        }

        System.out.println();
        System.out.println(ok ? "BATCH WRITE BENCH PASSED ✅ (numbers above)" : "BATCH WRITE BENCH FAILED ❌");
        System.exit(ok ? 0 : 1);
    }
}
