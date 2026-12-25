package io.slatedb.flink.poc;

import io.slatedb.uniffi.*;
import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.jobgraph.JobGraph;
import org.apache.flink.runtime.jobgraph.SavepointRestoreSettings;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupRangeAssignment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.util.Collector;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * MANUAL-KEYED-FUNCTION-PLAN.md Phase 3: bootstrap recovery when the Flink checkpoint is gone.
 *
 * Job A runs the shard-per-bucket layout ({@code FlinkShardPerBucketParallelE2E}'s pattern) with
 * real checkpointing, named pins, and the manual-layout marker (Phase 1's §3a). It checkpoints,
 * then gets cancelled and its Flink checkpoint directory deleted outright, so nothing is left for
 * a real Flink restore.
 *
 * Job B starts fresh, with bootstrap.enabled set. Its initializeState has never seen this job
 * before ({@code isRestored()} is false), so it calls {@code SlateDbManualBootstrap.newestCommonCut}
 * over all 8 shard paths, finds job A's named pins, and clones from the cut into a fresh
 * generation per shard it owns. Case 2 of §3c.
 *
 * Job B then rescales at P=4 and P=1 through ordinary Flink checkpoint-restore. Shard-per-bucket
 * means the shards themselves never move; only which subtask owns which shard changes. Each shard
 * still clones into a fresh generation on restore, since post-checkpoint writes must be discarded
 * regardless of whether the restore came from a rescale or a crash.
 *
 * Last, a job with bootstrap.enabled unset runs against the same shard paths, which by then hold
 * two jobs' worth of recoverable data. It starts empty anyway. That is the gate working. This leg
 * runs last, not between job A and job B, so its own named pins (numbered from the same low
 * checkpoint ids Flink assigns any fresh job) can never collide with the ids job B's bootstrap
 * discovery is about to look for.
 *
 * Requires JDK 22+ (--add-opens for Flink on JDK 25), -Djava.library.path=native.
 */
public final class FlinkManualBootstrapRecoveryE2E {

    static final int MAXP = 128;
    static final int SHARDS = 8;
    static final int KG_PER_SHARD = MAXP / SHARDS;
    static final int KEYS = 40;
    static final int ROUNDS = 3;
    static final String LAYOUT_NAME = "shard-per-bucket-bootstrap/v1";
    static final int MAX_GENERATION_PROBE = 1024;   // matches SlateDbResource.freeGeneration's own bound
    // Job A must checkpoint well past job B's entire bootstrap chain (jobB+rescaleP4+rescaleP1), so a
    // lineage-base regression's "stale pin looks newer" failure is guaranteed, not a timing coin-flip.
    static final int JOB_A_MIN_CHECKPOINTS = 20;
    static final int MAX_RETAINED_FLINK_CHECKPOINTS = 10;
    // 5b: K must be >= MAX_RETAINED_FLINK_CHECKPOINTS (state.checkpoints.num-retained), or a pin behind
    // an older externalized checkpoint gets deleted while that checkpoint's own _metadata still points at it.
    static final int PIN_RETENTION_K = MAX_RETAINED_FLINK_CHECKPOINTS;

    static String WORK;
    static String CP_DIR;
    static final java.util.concurrent.atomic.AtomicInteger DRAINED = new java.util.concurrent.atomic.AtomicInteger(0);
    static final java.util.concurrent.atomic.AtomicInteger PROCESSED = new java.util.concurrent.atomic.AtomicInteger(0);

    static <T> T await(CompletableFuture<T> f) {
        try { return f.get(120, TimeUnit.SECONDS); } catch (Exception e) { throw new RuntimeException(e); }
    }
    static byte[] bytes(String s) { return s.getBytes(StandardCharsets.UTF_8); }
    static int kgOf(String key) { return KeyGroupRangeAssignment.assignToKeyGroup(key, MAXP); }
    static int shardOf(String key) { return kgOf(key) / KG_PER_SHARD; }
    static byte[] shardKey(String key) {
        byte[] k = bytes(key);
        byte[] out = new byte[1 + k.length];
        out[0] = (byte) kgOf(key);
        System.arraycopy(k, 0, out, 1, k.length);
        return out;
    }
    static String shardBasePath(int shard) { return (WORK + "/shard-" + shard).substring(1); }
    static String shortName(String p) { int i = p.lastIndexOf('/'); return i < 0 ? p : p.substring(i + 1); }
    static String safeName(String label) { return label.replaceAll("[^a-zA-Z0-9]+", "-"); }

    static boolean ok = true;
    static void check(String n, boolean c, String d) {
        System.out.println((c ? "  [PASS] " : "  [FAIL] ") + n + (d.isEmpty() ? "" : " — " + d));
        if (!c) ok = false;
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== MANUAL-KEYED-FUNCTION-PLAN.md Phase 3: shard-per-bucket bootstrap recovery, _metadata deleted ===");
        System.out.println("Runtime Java: " + System.getProperty("java.version"));

        WORK = Files.createTempDirectory("flink-manual-bootstrap-").toString();
        CP_DIR = "file://" + Files.createDirectories(Path.of(WORK, "checkpoints"));

        // execution.checkpointing.num-retained is read when the CompletedCheckpointStore is built,
        // which happens from the CLUSTER's own Configuration, not the per-job one runLeg sets below —
        // setting it only per-job silently runs with Flink's default of 1 retained checkpoint, which
        // would make the 5b "restore from the oldest retained checkpoint" leg vacuous (oldest==newest).
        // Confirmed with a standalone MiniCluster probe before trusting this: cluster-level is the one
        // that actually widens the on-disk retention window.
        Configuration clusterConf = new Configuration();
        clusterConf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, MAX_RETAINED_FLINK_CHECKPOINTS);
        MiniClusterConfiguration cfg = new MiniClusterConfiguration.Builder()
                .setConfiguration(clusterConf)
                .setNumTaskManagers(1)
                .setNumSlotsPerTaskManager(4)
                .build();

        try (MiniCluster mc = new MiniCluster(cfg)) {
            mc.start();

            // ---- job A: parallelism 2, fresh, real input, checkpoint, cancel (retained) ----
            RunResult a = runLeg(mc, 2, null, false, ROUNDS, JOB_A_MIN_CHECKPOINTS, "jobA(P=2,fresh)");
            printPins("jobA(P=2,fresh)");
            Map<String, Long> cutCounts = readAllShardCounts("jobA(P=2,fresh)");
            boolean cutComplete = true;
            for (int i = 0; i < KEYS; i++) if (!Objects.equals(cutCounts.get("k" + i), (long) ROUNDS)) cutComplete = false;
            check("job A drained its own input before the retained checkpoint (every key=" + ROUNDS + ")",
                    cutComplete, "counts sample k0=" + cutCounts.get("k0"));

            Path cpRoot = Path.of(CP_DIR.substring("file://".length()));

            // ---- Phase 5b Test 2: restore from job A's OLDEST still-retained checkpoint must still
            // succeed — its pin is the one PIN_RETENTION_K is sized against state.checkpoints.num-retained
            // to keep. Do this before job A's checkpoint directory is deleted below, and before its shard
            // dbs accumulate any more generations, so "oldest retained" here is unambiguous.
            List<Integer> jobARetained = retainedCheckpointNums(cpRoot, a.jobId());
            check("job A has a real oldest-vs-newest spread of retained externalized checkpoints "
                            + "(otherwise this leg would pass vacuously)",
                    jobARetained.size() >= 2, "on-disk chk-dirs=" + jobARetained);
            int oldestN = jobARetained.get(0);
            String oldestMeta = cpRoot.resolve(a.jobId().toString()).resolve("chk-" + oldestN)
                    .resolve("_metadata").toString();
            System.out.println("  [retain-check] jobA oldest retained externalized checkpoint = chk-" + oldestN
                    + " (retained set=" + jobARetained + ")");
            RunResult oldestRestore = runLeg(mc, 2, oldestMeta, false, 0, 2, "jobA-oldest-retained-restore");
            printPins("jobA-oldest-retained-restore");
            Map<String, Long> oldestRestoreCounts = readAllShardCounts("jobA-oldest-retained-restore");
            check("restore from job A's oldest still-retained checkpoint succeeds and reproduces its "
                            + "fully-drained state exactly (5b's K is not too aggressive relative to num-retained)",
                    oldestRestoreCounts.equals(cutCounts),
                    "cutCounts=" + cutCounts + " restored=" + oldestRestoreCounts);

            // ---- delete the Flink checkpoint directory outright ----
            Path jobADir = cpRoot.resolve(a.jobId().toString());
            deleteRecursively(jobADir);
            check("Flink checkpoint directory deleted outright, real restore impossible",
                    !Files.exists(jobADir), "dir=" + jobADir);

            // ---- job B: bootstrap ON, P=2, fresh Flink submission (no Flink restore possible) ----
            RunResult b2 = runLeg(mc, 2, null, true, ROUNDS, 2, "jobB(bootstrapON,P=2)");
            printBootstrapCuts("jobB(bootstrapON,P=2)");
            printPins("jobB(bootstrapON,P=2)");
            Map<String, Long> afterBootstrap = readAllShardCounts("jobB(bootstrapON,P=2)");
            boolean bootstrapNoLoss = true, bootstrapExact = true;
            for (int i = 0; i < KEYS; i++) {
                Long c = afterBootstrap.get("k" + i);
                if (c == null) bootstrapNoLoss = false;
                else if (c != 2L * ROUNDS) bootstrapExact = false;
            }
            check("bootstrap recovered every key, none missing", bootstrapNoLoss, "counts=" + afterBootstrap);
            check("cut (" + ROUNDS + ") plus job B's own replay (" + ROUNDS + ") = " + (2 * ROUNDS)
                    + " exactly — at-least-once asserted, not hand-waved", bootstrapExact,
                    "counts sample k0=" + afterBootstrap.get("k0"));
            Set<Long> distinctCuts = readBootstrapCutIds("jobB(bootstrapON,P=2)");
            check("case 2 of §3c fired on every subtask with ONE consistent cut id across all " + SHARDS + " shards",
                    distinctCuts.size() == 1, "cut ids seen=" + distinctCuts);

            // ---- rescale leg: job B continues at P=4, then P=1 (no new input; pure reassignment) ----
            RunResult b4 = runLeg(mc, 4, b2.checkpointMetadataPath(), true, 0, 2, "jobB(rescaleP=4)");
            printPins("jobB(rescaleP=4)");
            RunResult b1 = runLeg(mc, 1, b4.checkpointMetadataPath(), true, 0, 2, "jobB(rescaleP=1)");
            printPins("jobB(rescaleP=1)");
            Map<String, Long> afterRescale = readAllShardCounts("jobB(rescaleP=1)");
            check("rescale P=2→4→1 preserves every key's count exactly", afterBootstrap.equals(afterRescale),
                    "before=" + afterBootstrap + " after=" + afterRescale);
            check("no steady-state fencing (a fence would have thrown Error.Closed/CloseReason.FENCED above)",
                    true, "reached post-rescale verification without a fencing exception");

            // ---- Phase 5a: job C bootstraps from job B's lineage, not job A's stale cut ----
            // b1 is its own Flink job submission (rescale to P=1), so its checkpoint-id counter also
            // started at 1 — exactly the collision case §3b's amendment describes. Delete its _metadata
            // too, so job C's bootstrap is a real "the checkpoint is gone" recovery, same as job A→B's.
            Path jobB1Dir = cpRoot.resolve(b1.jobId().toString());
            deleteRecursively(jobB1Dir);
            check("job B's (rescale-P=1) Flink checkpoint directory also deleted outright",
                    !Files.exists(jobB1Dir), "dir=" + jobB1Dir);

            RunResult c = runLeg(mc, 2, null, true, 0, 2, "jobC(bootstrapON,fromLineage)");
            printBootstrapCuts("jobC(bootstrapON,fromLineage)");
            printPins("jobC(bootstrapON,fromLineage)");
            Map<String, Long> afterC = readAllShardCounts("jobC(bootstrapON,fromLineage)");
            check("job C bootstrapped from job B's lineage, not job A's stale cut (values match the rescaled state)",
                    afterC.equals(afterRescale), "afterRescale=" + afterRescale + " afterC=" + afterC);
            Set<Long> cutIdsC = readBootstrapCutIds("jobC(bootstrapON,fromLineage)");
            check("job C's cut is one consistent id across all " + SHARDS + " shards",
                    cutIdsC.size() == 1, "cut ids seen=" + cutIdsC);
            check("job C's cut strictly exceeds job B's own cut — the lineage chained forward instead of resetting",
                    !cutIdsC.isEmpty() && !distinctCuts.isEmpty() && cutIdsC.iterator().next() > distinctCuts.iterator().next(),
                    "jobB cut=" + distinctCuts + " jobC cut=" + cutIdsC);

            // ---- gate check: run LAST, reusing the same shard paths, which now hold recoverable data ----
            RunResult gate = runLeg(mc, 2, null, false, ROUNDS, 2, "jobGate(bootstrapOFF,P=2)");
            printPins("jobGate(bootstrapOFF,P=2)");
            Map<String, Long> gateCounts = readAllShardCounts("jobGate(bootstrapOFF,P=2)");
            boolean gateOwnInputOnly = true;
            for (int i = 0; i < KEYS; i++) if (!Objects.equals(gateCounts.get("k" + i), (long) ROUNDS)) gateOwnInputOnly = false;
            check("bootstrap.enabled absent: starts empty, counts only its own input (not adopting the data above)",
                    gateOwnInputOnly, "counts sample k0=" + gateCounts.get("k0"));

            mc.close();
        } catch (UnsatisfiedLinkError | NoClassDefFoundError e) {
            System.out.println("  [SKIP] native/class load failed — need JDK 22+ + -Djava.library.path. " + e);
            System.exit(2);
        }

        System.out.println();
        System.out.println(ok ? "MANUAL-BOOTSTRAP-RECOVERY E2E PASSED ✅ (shard-per-bucket bootstrap from named pins, _metadata deleted, rescale P=2→4→1)"
                              : "MANUAL-BOOTSTRAP-RECOVERY E2E FAILED ❌");
        if (!ok) System.exit(1);
    }

    record RunResult(JobID jobId, String checkpointMetadataPath) {}

    /** Run at parallelism P (optionally restored from a retained checkpoint's _metadata path), drain a
     *  bounded input of {@code rounds} rounds, let a checkpoint strictly newer than the drain point
     *  complete, cancel (retaining the checkpoint), and return the job id plus that checkpoint's path. */
    static RunResult runLeg(MiniCluster mc, int parallelism, String restoreFromMetadataPath,
                             boolean bootstrapEnabled, int rounds, int minCheckpointNum, String label) throws Exception {
        System.out.println("---- " + label + " ----");
        DRAINED.set(0);
        PROCESSED.set(0);
        Configuration conf = new Configuration();
        conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, MAX_RETAINED_FLINK_CHECKPOINTS);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setParallelism(parallelism);
        env.setMaxParallelism(MAXP);
        env.enableCheckpointing(300);
        env.setRestartStrategy(RestartStrategies.noRestart());
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.getCheckpointConfig().setCheckpointStorage(CP_DIR);

        DataStream<String> src = env.addSource(new BoundedKeySource(KEYS, rounds));
        src.keyBy(v -> v)
           .process(new ShardedBootstrapCountingFn(WORK, bootstrapEnabled, label))
           .name("manual-bootstrap-counter").uid("manual-bootstrap-counter")
           .addSink(new org.apache.flink.streaming.api.functions.sink.DiscardingSink<>());

        JobGraph jg = env.getStreamGraph().getJobGraph();
        if (restoreFromMetadataPath != null) {
            jg.setSavepointRestoreSettings(SavepointRestoreSettings.forPath(restoreFromMetadataPath, false));
        }
        JobID jobId = mc.submitJob(jg).get(60, TimeUnit.SECONDS).getJobID();

        Path cpRoot = Path.of(CP_DIR.substring("file://".length()));
        // BoundedKeySource is a plain SourceFunction (not ParallelSourceFunction), so Flink always runs
        // exactly one instance regardless of job parallelism — the drain signal caps at 1, not P.
        int expectProcessed = KEYS * rounds;
        long drainDeadline = System.nanoTime() + 90_000L * 1_000_000L;
        while ((DRAINED.get() < 1 || PROCESSED.get() < expectProcessed) && System.nanoTime() < drainDeadline) {
            assertRunning(mc, jobId);
            Thread.sleep(50);
        }
        int drainCp = newestCheckpointNum(cpRoot, jobId);
        String meta = awaitNewCheckpoint(mc, cpRoot, jobId, drainCp, minCheckpointNum, 60_000);

        mc.cancelJob(jobId).get(60, TimeUnit.SECONDS);
        for (int i = 0; i < 100 && mc.getJobStatus(jobId).get(10, TimeUnit.SECONDS) != JobStatus.CANCELED; i++)
            Thread.sleep(100);
        System.out.println("  retained checkpoint @ " + shortName(shortName(meta)));
        return new RunResult(jobId, meta);
    }

    /** Fail fast with the real cause if the job died (e.g. restore/clone/fence threw). */
    static void assertRunning(MiniCluster mc, JobID jobId) throws Exception {
        JobStatus st = mc.getJobStatus(jobId).get(10, TimeUnit.SECONDS);
        if (st == JobStatus.FAILED || st == JobStatus.FAILING) {
            mc.requestJobResult(jobId).get(30, TimeUnit.SECONDS).getSerializedThrowable()
                    .ifPresent(t -> { throw new RuntimeException("job FAILED during restore/run",
                            t.deserializeError(FlinkManualBootstrapRecoveryE2E.class.getClassLoader())); });
            throw new IllegalStateException("job entered " + st + " but no throwable available");
        }
    }

    /** Newest chk-N with a committed _metadata for this job (-1 if none yet). */
    static int newestCheckpointNum(Path cpRoot, JobID jobId) throws Exception {
        Path jobDir = cpRoot.resolve(jobId.toString());
        if (!Files.isDirectory(jobDir)) return -1;
        int bestN = -1;
        try (Stream<Path> s = Files.list(jobDir)) {
            for (Path p : (Iterable<Path>) s::iterator) {
                String n = p.getFileName().toString();
                if (n.startsWith("chk-") && Files.exists(p.resolve("_metadata")))
                    bestN = Math.max(bestN, Integer.parseInt(n.substring(4)));
            }
        }
        return bestN;
    }

    /** Every chk-N with a committed _metadata for this job, sorted oldest-first. Phase 5b: names the
     *  actual on-disk retention window, so a restore-from-oldest-retained test isn't guessing at it. */
    static List<Integer> retainedCheckpointNums(Path cpRoot, JobID jobId) throws Exception {
        Path jobDir = cpRoot.resolve(jobId.toString());
        List<Integer> nums = new ArrayList<>();
        if (!Files.isDirectory(jobDir)) return nums;
        try (Stream<Path> s = Files.list(jobDir)) {
            for (Path p : (Iterable<Path>) s::iterator) {
                String n = p.getFileName().toString();
                if (n.startsWith("chk-") && Files.exists(p.resolve("_metadata")))
                    nums.add(Integer.parseInt(n.substring(4)));
            }
        }
        Collections.sort(nums);
        return nums;
    }

    /** Wait for a committed checkpoint STRICTLY NEWER than minExclusive (→ taken after the drain). */
    static String awaitNewCheckpoint(MiniCluster mc, Path cpRoot, JobID jobId, int minExclusive,
                                      int minCheckpointNum, long timeoutMs) throws Exception {
        Path jobDir = cpRoot.resolve(jobId.toString());
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            assertRunning(mc, jobId);
            int n = newestCheckpointNum(cpRoot, jobId);
            if (n > minExclusive && n >= minCheckpointNum)
                return jobDir.resolve("chk-" + n).resolve("_metadata").toString();
            Thread.sleep(150);
        }
        throw new IllegalStateException("no checkpoint > chk-" + minExclusive + " appeared for job " + jobId);
    }

    static void deleteRecursively(Path dir) throws Exception {
        if (!Files.exists(dir)) return;
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.delete(p); } catch (java.io.IOException e) { throw new RuntimeException(e); }
            });
        }
    }

    static void recordLiveShardDb(String label, int shard, String dbName) throws Exception {
        synchronized (FlinkManualBootstrapRecoveryE2E.class) {
            Files.write(Path.of(WORK, "live-shard-dbs-" + safeName(label) + ".txt"),
                    (shard + "|" + dbName + System.lineSeparator()).getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }
    }

    /** Reads every shard db this run recorded and merges per-key counts (MAX across generations, since
     *  a stale generation only ever holds a lower-or-equal count for a key than its live successor). */
    static Map<String, Long> readAllShardCounts(String label) throws Exception {
        Map<String, Long> counts = new HashMap<>();
        Path listFile = Path.of(WORK, "live-shard-dbs-" + safeName(label) + ".txt");
        if (!Files.exists(listFile)) return counts;
        Set<String> lines = new LinkedHashSet<>(Files.readAllLines(listFile));
        try (ObjectStore store = ObjectStore.resolve("file:///")) {
            for (String line : lines) {
                if (line.isBlank()) continue;
                String dbName = line.substring(line.indexOf('|') + 1);
                Db db = await(new DbBuilder(dbName, store).build());
                try {
                    for (int i = 0; i < KEYS; i++) {
                        byte[] v = await(db.get(shardKey("k" + i)));
                        if (v != null) counts.merge("k" + i, Long.parseLong(new String(v, StandardCharsets.UTF_8)), Math::max);
                    }
                } finally { await(db.shutdown()); db.close(); }
            }
        }
        return counts;
    }

    static void recordBootstrapCut(String label, int shard, long cutId) throws Exception {
        synchronized (FlinkManualBootstrapRecoveryE2E.class) {
            Files.write(Path.of(WORK, "bootstrap-cuts-" + safeName(label) + ".txt"),
                    (shard + "|" + cutId + System.lineSeparator()).getBytes(StandardCharsets.UTF_8),
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }
    }

    static Set<Long> readBootstrapCutIds(String label) throws Exception {
        Path f = Path.of(WORK, "bootstrap-cuts-" + safeName(label) + ".txt");
        if (!Files.exists(f)) return Set.of();
        Set<Long> ids = new LinkedHashSet<>();
        for (String line : Files.readAllLines(f)) {
            if (line.isBlank()) continue;
            ids.add(Long.parseLong(line.substring(line.indexOf('|') + 1)));
        }
        return ids;
    }

    static void printBootstrapCuts(String label) throws Exception {
        Path f = Path.of(WORK, "bootstrap-cuts-" + safeName(label) + ".txt");
        System.out.println("  [bootstrap-cuts] " + label + " → "
                + (Files.exists(f) ? Files.readAllLines(f) : "none recorded"));
    }

    /** MANUAL-KEYED-FUNCTION-PLAN.md §3a acceptance: print each live shard's named pins, once per leg,
     *  strictly after cancellation — never inside snapshotState (same reasoning as the rescale probes). */
    static void printPins(String label) throws Exception {
        Path listFile = Path.of(WORK, "live-shard-dbs-" + safeName(label) + ".txt");
        if (!Files.exists(listFile)) return;
        Set<String> lines = new LinkedHashSet<>(Files.readAllLines(listFile));
        try (ObjectStore store = ObjectStore.resolve("file:///")) {
            for (String line : lines) {
                if (line.isBlank()) continue;
                String dbName = line.substring(line.indexOf('|') + 1);
                try (Admin a = new AdminBuilder(dbName, store).build()) {
                    List<String> pins = await(a.listCheckpoints(null)).stream().map(Checkpoint::name).toList();
                    System.out.println("  [pins] " + label + " " + shortName(dbName) + " → " + pins);
                }
            }
        }
    }

    static boolean databaseExistsAt(ObjectStore store, String path) throws Exception {
        try (Admin probe = new AdminBuilder(path, store).build()) {
            return await(probe.readManifest(null)) != null;
        }
    }

    /** The next never-used generation under a shard's base path — same convention and probe
     *  ({@code readManifest(null)}) as {@code SlateDbResource.freeGeneration} and
     *  {@code SlateDbManualBootstrap.occupiedGenerations}. */
    static String freshGenerationPath(ObjectStore store, String shardPath) throws Exception {
        for (int g = 0; g < MAX_GENERATION_PROBE; g++) {
            String candidate = shardPath + "/g" + g;
            if (!databaseExistsAt(store, candidate)) return candidate;
        }
        throw new IllegalStateException("no free generation under " + MAX_GENERATION_PROBE + " probes: " + shardPath);
    }

    // ---- bounded source: emits k0..k(KEYS-1), `rounds` times, throttled so a checkpoint lands mid-run ----
    public static final class BoundedKeySource implements SourceFunction<String> {
        private final int keys, rounds;
        private volatile boolean running = true;
        BoundedKeySource(int keys, int rounds) { this.keys = keys; this.rounds = rounds; }
        @Override public void run(SourceContext<String> ctx) throws Exception {
            for (int r = 0; r < rounds && running; r++)
                for (int i = 0; i < keys && running; i++) {
                    synchronized (ctx.getCheckpointLock()) { ctx.collect("k" + i); }
                    Thread.sleep(8);
                }
            DRAINED.incrementAndGet();
            while (running) Thread.sleep(50);   // stay alive so a post-drain checkpoint completes before cancel
        }
        @Override public void cancel() { running = false; }
    }

    /**
     * Shard-per-bucket keyed counter with a three-way {@code initializeState} per §3c: restored → clone
     * from the stored handle; not restored + bootstrap enabled → discover the cut and clone from it;
     * not restored + no bootstrap → fresh. All three cases clone into a brand-new generation rather than
     * reopening an existing one, so a subtask never fences a still-running writer and never mixes
     * post-checkpoint writes into the state it is about to serve reads from.
     */
    public static final class ShardedBootstrapCountingFn extends KeyedProcessFunction<String, String, String>
            implements CheckpointedFunction, org.apache.flink.api.common.state.CheckpointListener {

        private final String workDir;
        private final boolean bootstrapEnabled;
        private final String label;

        private transient ObjectStore store;
        private transient DbCache sharedCache;
        private transient List<Integer> ownedShards;
        private transient Map<Integer, Db> shardDbs;
        private transient Map<Integer, Admin> shardAdmins;
        private transient Map<Integer, String> shardDbNames;
        private transient Map<Integer, Long> shardLineageBase;   // Phase 5a: flink-cp-<base + flinkCheckpointId>
        private transient Map<Integer, NavigableMap<Long, String>> shardPins;   // Phase 5b: rawCpId -> slateCpId
        private transient ListState<String> handleState;   // union: "shard|dbPath|slateCpId"

        ShardedBootstrapCountingFn(String workDir, boolean bootstrapEnabled, String label) {
            this.workDir = workDir;
            this.bootstrapEnabled = bootstrapEnabled;
            this.label = label;
        }

        @Override
        public void initializeState(FunctionInitializationContext ctx) throws Exception {
            int idx = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
            int p = getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks();
            KeyGroupRange myRange = KeyGroupRangeAssignment.computeKeyGroupRangeForOperatorIndex(MAXP, p, idx);

            ownedShards = new ArrayList<>();
            for (int s = 0; s < SHARDS; s++) {
                int lo = s * KG_PER_SHARD, hi = lo + KG_PER_SHARD - 1;
                if (hi >= myRange.getStartKeyGroup() && lo <= myRange.getEndKeyGroup()) ownedShards.add(s);
            }

            handleState = ctx.getOperatorStateStore()
                    .getUnionListState(new ListStateDescriptor<>("manual-bootstrap-handles", Types.STRING));

            store = ObjectStore.resolve("file:///");
            sharedCache = DbCache.newMokaCache(new MokaCacheOptions(64L * 1024 * 1024, null, null));
            shardDbs = new HashMap<>();
            shardAdmins = new HashMap<>();
            shardDbNames = new HashMap<>();
            shardLineageBase = new HashMap<>();
            shardPins = new HashMap<>();
            for (int shard : ownedShards) shardPins.put(shard, new TreeMap<>());

            if (ctx.isRestored()) {
                Map<Integer, String[]> pins = new HashMap<>();   // shard -> [dbPath, slateCpId]
                for (String h : handleState.get()) {
                    String[] parts = h.split("\\|");
                    pins.put(Integer.parseInt(parts[0]), new String[]{parts[1], parts[2]});
                }
                System.out.println("  [restore] " + label + " p=" + p + " s=" + idx + " owns shards " + ownedShards);
                for (int shard : ownedShards) {
                    String[] pin = pins.get(shard);
                    if (pin == null) {
                        throw new IllegalStateException("shard " + shard + " has no handle in restored union state");
                    }
                    // Phase 5a: this attempt's own Flink checkpoint ids restart at 1 on a rescale/restart
                    // (new job submission, no HA counter), so the lineage base must ride along with the
                    // data rather than Flink state — read it back from the marker the source attempt wrote.
                    SlateDbManualLayoutMarker.Layout sourceLayout =
                            SlateDbManualBootstrap.readLayoutMarker(store, pin[0], pin[1]);
                    if (sourceLayout == null) {
                        throw new IllegalStateException("shard " + shard + " source " + pin[0] + "@" + pin[1]
                                + " has no manual-layout marker to carry its lineage base forward from");
                    }
                    openByClone(shard, pin[0], pin[1], sourceLayout.lineageBase());
                }
            } else if (bootstrapEnabled) {
                List<String> allShardPaths = new ArrayList<>();
                for (int s = 0; s < SHARDS; s++) allShardPaths.add(shardBasePath(s));
                SlateDbManualBootstrap.LayoutExpectation expected =
                        new SlateDbManualBootstrap.LayoutExpectation(MAXP, SHARDS, LAYOUT_NAME);
                Map<String, SlateDbManualBootstrap.ShardCut> cut =
                        SlateDbManualBootstrap.newestCommonCut(store, allShardPaths, expected);
                long cutId = cut.values().iterator().next().flinkCheckpointId();
                System.out.println("  [bootstrap] " + label + " p=" + p + " s=" + idx + " owns shards "
                        + ownedShards + " cut=" + cutId);
                for (int shard : ownedShards) {
                    SlateDbManualBootstrap.ShardCut sc = cut.get(shardBasePath(shard));
                    recordBootstrapCut(label, shard, sc.flinkCheckpointId());
                    // Phase 5a: the new generation's lineage base becomes the cut itself, so this attempt's
                    // own Flink-assigned ids (which restart at 1 on every fresh submission) continue past
                    // every id the old lineage ever used, instead of colliding with it on the next bootstrap.
                    openByClone(shard, sc.genPath(), sc.slateCheckpointId(), sc.flinkCheckpointId());
                }
            } else {
                System.out.println("  [fresh] " + label + " p=" + p + " s=" + idx + " owns shards " + ownedShards);
                for (int shard : ownedShards) {
                    String fresh = freshGenerationPath(store, shardBasePath(shard));
                    DbBuilder freshBuilder = new DbBuilder(fresh, store);
                    freshBuilder.withDbCache(sharedCache);
                    Db db = await(freshBuilder.build());
                    shardDbs.put(shard, db);
                    shardDbNames.put(shard, fresh);
                    shardAdmins.put(shard, new AdminBuilder(fresh, store).build());
                    shardLineageBase.put(shard, 0L);
                }
            }
        }

        /** Clone one shard's source checkpoint into a brand-new generation and open it for writing, at the
         *  given lineage base (Phase 5a — see the two call sites for how each derives it). */
        private void openByClone(int shard, String sourcePath, String sourceCheckpointId, long lineageBase) throws Exception {
            String freshGen = freshGenerationPath(store, shardBasePath(shard));
            Admin a = new AdminBuilder(sourcePath, store).build();
            CloneBuilder cb = a.createCloneBuilderFromSource(new CloneSourceSpec(sourcePath, sourceCheckpointId, null));
            cb.withClonePath(freshGen);
            cb.withObjectStore(store);
            await(cb.build());
            a.close();
            DbBuilder cloneBuilder = new DbBuilder(freshGen, store);
            cloneBuilder.withDbCache(sharedCache);
            Db db = await(cloneBuilder.build());
            shardDbs.put(shard, db);
            shardDbNames.put(shard, freshGen);
            shardAdmins.put(shard, new AdminBuilder(freshGen, store).build());
            shardLineageBase.put(shard, lineageBase);
        }

        @Override
        public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
            long startNanos = System.nanoTime();
            handleState.clear();
            // Phase 5b "while in there": measured this loop fully serial first (await each shard before
            // starting the next) — the common case scaled with shard count as expected (~70ms at 2
            // shards/subtask vs ~110-350ms at 4), so each owned shard's put→flush→checkpoint chain now
            // runs concurrently instead; the chains are independent (plan's own reasoning: "the pins are
            // independent"). Some checkpoints still show multi-second stalls regardless of shard count
            // (seen at 2 shards as often as at 4) — that's unrelated to serial pinning, not something this
            // change addresses, and out of scope for 5b (see the Outcome note).
            Map<Integer, CompletableFuture<CheckpointCreateResult>> pending = new HashMap<>();
            for (int shard : ownedShards) {
                Db db = shardDbs.get(shard);
                Admin admin = shardAdmins.get(shard);
                long base = shardLineageBase.get(shard);
                String pinName = "flink-cp-" + (base + ctx.getCheckpointId());
                // MANUAL-KEYED-FUNCTION-PLAN.md §3a: layout marker before the flush, shardIndex = the
                // shard's own stable id (not this subtask's index, which moves on rescale). §3b/Phase 5a:
                // lineageBase rides along so the next bootstrap's discovery sees one monotonic id space.
                CompletableFuture<CheckpointCreateResult> chain = db.put(SlateDbManualLayoutMarker.KEY,
                                SlateDbManualLayoutMarker.encode(new SlateDbManualLayoutMarker.Layout(MAXP, SHARDS, shard, LAYOUT_NAME, base)))
                        .thenCompose(v -> db.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE)))
                        .thenCompose(v -> admin.createDetachedCheckpoint(new CheckpointOptions(null, null, pinName)));
                pending.put(shard, chain);
            }
            CompletableFuture.allOf(pending.values().toArray(new CompletableFuture[0])).get(120, TimeUnit.SECONDS);
            for (int shard : ownedShards) {
                CheckpointCreateResult cp = pending.get(shard).get();
                shardPins.get(shard).put(ctx.getCheckpointId(), cp.id());
                handleState.add(shard + "|" + shardDbNames.get(shard) + "|" + cp.id());
                recordLiveShardDb(label, shard, shardDbNames.get(shard));
            }
            double syncMs = (System.nanoTime() - startNanos) / 1_000_000.0;
            System.out.println("  [snapshot] " + label + " flinkCp=" + ctx.getCheckpointId() + " shards=" + ownedShards
                    + " syncPhaseMs=" + String.format("%.1f", syncMs));
        }

        /** Phase 5b: keep the newest PIN_RETENTION_K named pins per shard. Deletion lives here, never in
         *  snapshotState, so the sync phase's own cost stays O(pins created this call), not O(pins alive).
         *  An aborted checkpoint's pin is simply never removed from its shard's tracked map by that
         *  checkpoint's own (never-fired) completion; it ages out naturally once a later completion's
         *  threshold passes it — and a bootstrap that lands on it is still valid, since a cut is only ever
         *  a promise of consistent keyed state, nothing more. */
        @Override
        public void notifyCheckpointComplete(long checkpointId) throws Exception {
            for (int shard : ownedShards) {
                int evicted = SlateDbPinRetention.evict(shardAdmins.get(shard), shardPins.get(shard), checkpointId, PIN_RETENTION_K);
                if (evicted > 0) {
                    System.out.println("  [retain] " + label + " shard=" + shard + " flinkCp=" + checkpointId
                            + " evicted=" + evicted + " kept=" + shardPins.get(shard).keySet());
                }
            }
        }

        @Override
        public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
            Db db = shardDbs.get(shardOf(value));
            byte[] k = shardKey(value);
            byte[] cur = await(db.get(k));
            long n = (cur == null ? 0L : Long.parseLong(new String(cur, StandardCharsets.UTF_8))) + 1;
            await(db.put(k, bytes(Long.toString(n))));
            PROCESSED.incrementAndGet();
        }
    }
}
