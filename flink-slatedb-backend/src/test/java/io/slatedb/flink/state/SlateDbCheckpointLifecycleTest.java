package io.slatedb.flink.state;

import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyedStateHandle;

import io.slatedb.uniffi.Admin;
import io.slatedb.uniffi.AdminBuilder;
import io.slatedb.uniffi.Checkpoint;
import io.slatedb.uniffi.FlushOptions;
import io.slatedb.uniffi.FlushType;
import io.slatedb.uniffi.ObjectStore;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * The pinned-checkpoint lifecycle, driven through {@link SlateDbResource} rather than a Flink job.
 *
 * <p>A job cannot reach these paths on purpose. A finite {@code checkpoint.lifetime} expires on wall-clock
 * time, and the orphan sweep needs a crash between pinning a checkpoint and Flink confirming it. Both are
 * reachable from here, because the resource is the thing that pins, refreshes and sweeps.
 *
 * <p>A plain main, same as the other tests in this package.
 */
public class SlateDbCheckpointLifecycleTest {

    private static boolean ok = true;

    private static void check(String name, boolean cond, String detail) {
        System.out.println(
                (cond ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " - " + detail));
        if (!cond) {
            ok = false;
        }
    }

    private static final int KEY_GROUPS = 8;
    private static final KeyGroupRange WHOLE = new KeyGroupRange(0, KEY_GROUPS - 1);

    /**
     * The local store is rooted at {@code file:///} and the whole path goes in the db path, minus its
     * leading slash. {@code ObjectStore.resolve} rejects {@code file:///tmp/x} with "invalid object store
     * path, provide path to builder instead", so the split is not a stylistic choice.
     */
    private static final String STORE_URI = "file:///";

    /**
     * This test never restores a canonical savepoint, so {@code open}'s key serializer and
     * classloader (needed only on that path, MIGRATION-PLAN.md Phase 2) are never actually used;
     * any serializer and this class's own loader satisfy the signature.
     */
    private static final ClassLoader CLASS_LOADER = SlateDbCheckpointLifecycleTest.class.getClassLoader();

    /** The temp directory every db path in this test hangs off, without its leading slash. */
    private static String root;

    public static void main(String[] args) throws Exception {
        root = Files.createTempDirectory("slatedb-cp-lifecycle").toString().substring(1);
        System.out.println("=== SlateDB checkpoint lifecycle ===");
        System.out.println("root: /" + root);

        finiteLifetimeIsRefreshed();
        unboundedLifetimeIsLeftAlone();
        restartInPlace();
        orphansAreSwept();
        pathReuseAfterCleanClose();

        System.out.println(
                ok
                        ? "\nRESULT: PASS - pinned checkpoints get refreshed, and orphans get swept"
                        : "\nRESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    /**
     * A finite lifetime gets an expiry, the refresh pushes it forward, and the rate limit holds the refresh
     * back until a fraction of the lifetime has passed.
     */
    private static void finiteLifetimeIsRefreshed() throws Exception {
        System.out.println("\n-- a finite lifetime, refreshed --");
        String path = "db/finite";
        // 3s lifetime at fraction 0.5 means the refresh fires at most once per 1.5s - short enough to
        // wait out and long enough that the two-calls-in-a-row case is unambiguous.
        SlateDbResource resource = resource(path, 3_000L, 0.5, true);
        resource.open(Collections.emptyList(), StringSerializer.INSTANCE, CLASS_LOADER);
        try {
            resource.checkpoint(1L, Map.of("count", 1), false);
            Checkpoint pinned = onlyFlinkCheckpoint(path);
            check(
                    "a finite lifetime pins with an expiry",
                    pinned != null && pinned.expireTimeSecs() != null,
                    pinned == null ? "no flink-cp-* pin" : "expires at " + pinned.expireTimeSecs());
            long firstExpiry = pinned.expireTimeSecs();

            // The expiry is in seconds, so a refresh has to land in a later second to be visible - 1.1s
            // is the shortest sleep that is guaranteed to cross at least one second boundary, since
            // Thread.sleep never returns before its argument has elapsed.
            Thread.sleep(1_100L);
            resource.refreshCheckpoints();
            long afterFirstRefresh = onlyFlinkCheckpoint(path).expireTimeSecs();
            check(
                    "the first refresh pushes the expiry forward",
                    afterFirstRefresh > firstExpiry,
                    firstExpiry + " -> " + afterFirstRefresh);

            // Inside the 1.5s window. Nothing should move.
            Thread.sleep(700L);
            resource.refreshCheckpoints();
            long afterSecondRefresh = onlyFlinkCheckpoint(path).expireTimeSecs();
            check(
                    "a refresh inside the interval is skipped",
                    afterSecondRefresh == afterFirstRefresh,
                    "still " + afterSecondRefresh + ", so it is not a manifest write per checkpoint");

            // Past the 1.5s window from the first refresh (700ms elapsed above + 1100ms here = 1.8s).
            Thread.sleep(1_100L);
            resource.refreshCheckpoints();
            long afterThirdRefresh = onlyFlinkCheckpoint(path).expireTimeSecs();
            check(
                    "a refresh past the interval fires again",
                    afterThirdRefresh > afterSecondRefresh,
                    afterSecondRefresh + " -> " + afterThirdRefresh);

            // Two pins at once is the normal state between a checkpoint and its confirmation, and the older
            // one is what a restore uses if the newer never completes. So both have to be refreshed.
            resource.checkpoint(2L, Map.of("count", 1), false);
            Thread.sleep(1_800L);
            resource.refreshCheckpoints();
            List<Checkpoint> both = flinkCheckpoints(path);
            boolean allMoved = both.size() == 2;
            for (Checkpoint c : both) {
                allMoved &= c.expireTimeSecs() != null && c.expireTimeSecs() > afterThirdRefresh;
            }
            check(
                    "every pin is refreshed, not only the newest",
                    allMoved,
                    both.size() + " pins, expiries " + expiries(both));
        } finally {
            resource.close();
        }
    }

    /** The default. No expiry to push forward, and the refresh does not go near the object store. */
    private static void unboundedLifetimeIsLeftAlone() throws Exception {
        System.out.println("\n-- the unbounded default --");
        String path = "db/unbounded";
        SlateDbResource resource = resource(path, 0L, 0.33, true);
        resource.open(Collections.emptyList(), StringSerializer.INSTANCE, CLASS_LOADER);
        try {
            resource.checkpoint(1L, Map.of("count", 1), false);
            Checkpoint pinned = onlyFlinkCheckpoint(path);
            check(
                    "an unbounded lifetime pins with no expiry",
                    pinned != null && pinned.expireTimeSecs() == null,
                    pinned == null ? "no pin" : "expireTimeSecs=" + pinned.expireTimeSecs());
            resource.refreshCheckpoints();
            check(
                    "refreshing an unbounded pin leaves it unbounded",
                    onlyFlinkCheckpoint(path).expireTimeSecs() == null,
                    "a refresh with a finite lifetime would have given it one");
        } finally {
            resource.close();
        }
    }

    /**
     * The failover case: a subtask dies and restarts inside the same job, so it gets the same base path and a
     * handle pointing at the database it just died on.
     *
     * <p>This is the recovery path a job takes most often, and the one where the clone's source and target
     * would be the same database. Generations are what keep them apart.
     */
    private static void restartInPlace() throws Exception {
        System.out.println("\n-- a restart onto the same base path --");
        String base = "db/inplace";
        SlateDbResource first = resource(base, 0L, 0.33, true);
        first.open(Collections.emptyList(), StringSerializer.INSTANCE, CLASS_LOADER);
        SlateDbCheckpointPointer pointer;
        String firstPath;
        try {
            first.getDb().put("k".getBytes(), "checkpointed".getBytes()).get();
            pointer = first.checkpoint(7L, Map.of("count", 1), false);
            // A write the checkpoint does not contain, which is what a dead attempt leaves behind. Flink
            // replays the records that produced it, so it must not survive into the restart.
            first.getDb().put("after".getBytes(), "post-checkpoint".getBytes()).get();
            first.getDb().flushWithOptions(new FlushOptions(FlushType.MEM_TABLE)).get();
            firstPath = first.getDbPath();
        } finally {
            first.close();
        }
        check(
                "the first attempt took generation 0",
                firstPath.endsWith("/g0"),
                firstPath.substring(firstPath.lastIndexOf('/') + 1));

        SlateDbResource second = resource(base, 0L, 0.33, true);
        String failure = null;
        String secondPath = null;
        byte[] restored = null;
        byte[] leftover = null;
        try {
            second.open(List.of(pointer.toKeyedStateHandle()), StringSerializer.INSTANCE, CLASS_LOADER);
            secondPath = second.getDbPath();
            restored = second.getDb().get("k".getBytes()).get();
            leftover = second.getDb().get("after".getBytes()).get();
        } catch (Exception e) {
            failure = e.getClass().getSimpleName() + ": " + e.getMessage();
        } finally {
            second.close();
        }

        check(
                "a subtask restarting in place opens without a clone-onto-itself error",
                failure == null,
                failure == null ? "opened " + secondPath : failure);
        check(
                "the restart took the next generation",
                secondPath != null && secondPath.endsWith("/g1"),
                secondPath == null ? "did not open" : secondPath);
        check(
                "the restart reads what the checkpoint held",
                restored != null && "checkpointed".equals(new String(restored)),
                restored == null ? "null" : new String(restored));
        // The reason a generation is not optional. SlateDB clones into an occupied path and keeps what is
        // there, so reopening in place would resurrect a write Flink is about to replay.
        check(
                "the dead attempt's post-checkpoint write did not come back",
                leftover == null,
                leftover == null ? "gone, as the checkpoint says" : new String(leftover));
    }

    /**
     * The leak: pin three checkpoints, confirm none of them, and lose the process. The pins outlive it and
     * hold every SST their manifests name against compaction.
     *
     * <p>The sweep on the next open is what collects them, and what it must not collect is the checkpoint
     * being restored from or the unnamed pin a clone leaves at its parent.
     */
    private static void orphansAreSwept() throws Exception {
        System.out.println("\n-- orphans from a crash --");
        String source = "db/orphan-source";
        SlateDbResource crashing = resource(source, 0L, 0.33, true);
        crashing.open(Collections.emptyList(), StringSerializer.INSTANCE, CLASS_LOADER);
        SlateDbCheckpointPointer restoreFrom;
        String sourcePath;
        try {
            crashing.getDb().put("k".getBytes(), "v".getBytes()).get();
            crashing.checkpoint(1L, Map.of("count", 1), false);
            crashing.checkpoint(2L, Map.of("count", 1), false);
            restoreFrom = crashing.checkpoint(3L, Map.of("count", 1), false);
            sourcePath = crashing.getDbPath();
        } finally {
            // No notifyCheckpointComplete ever arrives, which is what a kill -9 looks like from here.
            crashing.close();
        }
        check(
                "a crash leaves every pinned checkpoint behind",
                flinkCheckpointsAt(sourcePath).size() == 3,
                flinkCheckpointsAt(sourcePath).size() + " pins at " + sourcePath);

        // A restore from checkpoint 3 into a different base path, which is what a job restarted from a
        // retained checkpoint does: a new JobID means a new path.
        String target = "db/orphan-target";
        SlateDbResource restored = resource(target, 0L, 0.33, true);
        restored.open(List.of(restoreFrom.toKeyedStateHandle()), StringSerializer.INSTANCE, CLASS_LOADER);
        try {
            List<Checkpoint> left = flinkCheckpointsAt(sourcePath);
            check(
                    "the sweep collects the pins below the one being restored from",
                    left.size() == 1,
                    left.size() + " left: " + names(left));
            check(
                    "the pin being restored from survives",
                    left.size() == 1 && "flink-cp-3".equals(left.get(0).name()),
                    left.isEmpty() ? "nothing left" : left.get(0).name());
            check(
                    "the clone's unnamed pin at its parent survives",
                    unnamedCheckpointsAt(sourcePath) > 0,
                    unnamedCheckpointsAt(sourcePath)
                            + " unnamed pin(s), which is what holds the SSTs the clone reads");
            check(
                    "the restored database reads what the source wrote",
                    "v".equals(new String(restored.getDb().get("k".getBytes()).get())),
                    "the sweep did not take anything the clone needed");
        } finally {
            restored.close();
        }
    }


    /**
     * Cobble's {@code freshBackendCanReuseCheckpointDirectoryAfterPreviousJobCloses}: the ordinary
     * case, no crash - a job finishes a checkpoint, shuts down cleanly, and a later job (same
     * operator path, same job id) restores from it. {@link #restartInPlace} covers the crash-with-
     * leftover-write variant; this is the plain one Cobble also pins.
     */
    private static void pathReuseAfterCleanClose() throws Exception {
        System.out.println("\n-- clean close, then reuse the same path --");
        String path = "db/reuse";
        SlateDbResource first = resource(path, 0L, 0.33, true);
        first.open(Collections.emptyList(), StringSerializer.INSTANCE, CLASS_LOADER);
        SlateDbCheckpointPointer pointer;
        try {
            first.getDb().put("k".getBytes(), "v".getBytes()).get();
            pointer = first.checkpoint(1L, Map.of("count", 1), false);
        } finally {
            first.close();
        }

        SlateDbResource second = resource(path, 0L, 0.33, true);
        String secondPath = null;
        byte[] restored = null;
        String failure = null;
        try {
            second.open(List.of(pointer.toKeyedStateHandle()), StringSerializer.INSTANCE, CLASS_LOADER);
            secondPath = second.getDbPath();
            restored = second.getDb().get("k".getBytes()).get();
        } catch (Exception e) {
            failure = e.getClass().getSimpleName() + ": " + e.getMessage();
        } finally {
            second.close();
        }

        check(
                "a fresh backend at the same path opens without error after a clean close",
                failure == null,
                failure == null ? "opened " + secondPath : failure);
        check(
                "it restores what the checkpoint held",
                restored != null && "v".equals(new String(restored)),
                restored == null ? "null" : new String(restored));
    }

    // ------------------------------------------------------------------------

    private static SlateDbResource resource(
            String dbPath, long lifetimeMs, double refreshFraction, boolean sweepOrphans) {
        return new SlateDbResource(
                STORE_URI,
                root + "/" + dbPath,
                WHOLE,
                KEY_GROUPS,
                new SlateDbKeyEncoder(KEY_GROUPS),
                "Zstd",
                lifetimeMs,
                Collections.emptyMap(),
                refreshFraction,
                sweepOrphans,
                // 1: orphansAreSwept() asserts only the checkpoint being restored from survives the sweep.
                1);
    }

    /**
     * Every {@code flink-cp-*} pin in a base path's generation 0, read through an Admin of this test's own.
     *
     * <p>Generation 0 is where a first open lands, which is every case here except the restart.
     */
    private static List<Checkpoint> flinkCheckpoints(String base) throws Exception {
        return flinkCheckpointsAt(root + "/" + base + "/g0");
    }

    /** Every {@code flink-cp-*} pin at a generation path, which is what {@code getDbPath} returns. */
    private static List<Checkpoint> flinkCheckpointsAt(String dbPath) throws Exception {
        List<Checkpoint> named = new ArrayList<>();
        for (Checkpoint c : allCheckpoints(dbPath)) {
            if (c.name() != null && c.name().startsWith(SlateDbResource.CHECKPOINT_NAME_PREFIX)) {
                named.add(c);
            }
        }
        return named;
    }

    private static long unnamedCheckpointsAt(String dbPath) throws Exception {
        return allCheckpoints(dbPath).stream()
                .filter(c -> c.name() == null || c.name().isEmpty())
                .count();
    }

    private static List<Checkpoint> allCheckpoints(String dbPath) throws Exception {
        try (ObjectStore store = ObjectStore.resolve(STORE_URI);
                Admin admin = new AdminBuilder(dbPath, store).build()) {
            // null is a name filter that matches everything. Passing the path returns nothing, which is a
            // trap worth writing down.
            return admin.listCheckpoints(null).get();
        }
    }

    private static Checkpoint onlyFlinkCheckpoint(String base) throws Exception {
        List<Checkpoint> named = flinkCheckpoints(base);
        return named.isEmpty() ? null : named.get(0);
    }

    private static String names(List<Checkpoint> checkpoints) {
        List<String> out = new ArrayList<>();
        for (Checkpoint c : checkpoints) {
            out.add(c.name());
        }
        return out.toString();
    }

    private static String expiries(List<Checkpoint> checkpoints) {
        List<Long> out = new ArrayList<>();
        for (Checkpoint c : checkpoints) {
            out.add(c.expireTimeSecs());
        }
        return out.toString();
    }
}
