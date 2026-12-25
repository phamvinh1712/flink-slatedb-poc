package io.slatedb.flink.state;

import org.apache.flink.api.common.JobID;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.slatedb.flink.state.SlateDbBackendJobTest.OBSERVE_EVERY;
import static io.slatedb.flink.state.SlateDbBackendJobTest.check;
import static io.slatedb.flink.state.SlateDbBackendJobTest.countManifestDirs;
import static io.slatedb.flink.state.SlateDbBackendJobTest.deleteRecursively;
import static io.slatedb.flink.state.SlateDbBackendJobTest.describe;
import static io.slatedb.flink.state.SlateDbBackendJobTest.disagreement;
import static io.slatedb.flink.state.SlateDbBackendJobTest.findLatestCheckpoint;
import static io.slatedb.flink.state.SlateDbBackendJobTest.lng;
import static io.slatedb.flink.state.SlateDbBackendJobTest.observations;
import static io.slatedb.flink.state.SlateDbBackendJobTest.runUntilCheckpoint;
import static io.slatedb.flink.state.SlateDbBackendJobTest.stateIdMaps;

/**
 * Runs the same job at parallelism 2, then 4, then 2, then 1, restoring each leg from the one before. The
 * state has to survive all of it.
 *
 * <p>Scaling up is the cheap direction. Every subtask gets one handle, so the restore is a clone with a
 * projection range that clips it to the key groups the subtask now owns, and nothing is read or copied.
 *
 * <p>Scaling down is where the work is, and it is the reason this test exists separately from
 * {@link SlateDbBackendJobTest}. A subtask that inherits key groups from several old subtasks gets several
 * handles, and a clone takes one source. So one handle is adopted and the rest are read at their checkpoints
 * and copied in key by key. That copy path rewrites the two-byte state id inside every key it moves, because
 * the same number can mean different states in the two databases. Getting that wrong does not throw: one
 * state reads another's bytes, and with a deserializer that happens to accept them, the job carries on with
 * garbage. So the checks are arithmetic rather than "did it start".
 *
 * <p>For that rewrite to be doing anything, the databases being merged have to disagree about the ids in the
 * first place. The process function rotates its registration order by subtask index, which is what makes the
 * fresh databases disagree, and this test asserts the disagreement survived to the merge rather than assuming
 * it. A restored subtask inherits its base handle's map, so the two subtasks after the 4 -> 2 merge both carry
 * a map descended from one p2 handle and their ids match; the 2 -> 1 merge is where two different lineages
 * meet.
 *
 * <p>Six keys instead of three, so a scale-down has more than one key group's worth to merge, and the last leg
 * merges every key group into one subtask.
 *
 * <p>The per-round consistency checks come from {@link SlateDbBackendJobTest}: after the n-th record for a
 * key the map's values sum to n, the reducing state holds n, the aggregating state holds the mean of 1..n, and
 * the list ends at n. A state id that got crossed with another's breaks one of those.
 *
 * <pre>
 * mvn -o test-compile
 * java --enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native \
 *      -cp "target/classes:target/test-classes:$(cat cp.txt)" \
 *      io.slatedb.flink.state.SlateDbRescaleJobTest
 * </pre>
 */
public class SlateDbRescaleJobTest {

    /**
     * Keys, more than {@link SlateDbBackendJobTest} uses. Six keys land in six key groups out of 128, and a
     * scale-down from 4 to 2 gives each surviving subtask two old ranges to merge, which is the case worth
     * testing.
     */
    private static final int RESCALE_KEYS = 6;

    /** How long each leg runs past its first checkpoint. Long enough to pass one observation round. */
    private static final long RUN_MS = 4000;

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: rescale 2 -> 4 -> 2 -> 1 ===");

        File stateDir = Files.createTempDirectory("slatedb-rescale-state").toFile();
        File checkpointDir = Files.createTempDirectory("slatedb-rescale-cp").toFile();
        File countsRoot = Files.createTempDirectory("slatedb-rescale-counts").toFile();

        try {
            Leg start = leg("parallelism 2", stateDir, checkpointDir, countsRoot, "p2a", null, 2);
            check(
                    "every key counted from 1 across 2 subtasks",
                    start.startsAtOne() && start.everyKeyObserved(),
                    describe(start.ranges) + ", " + start.rounds() + " rounds of reads");
            check(
                    "one SlateDB database per subtask",
                    countManifestDirs(stateDir) == 2,
                    countManifestDirs(stateDir) + " manifest directories");
            check("2 subtasks read back what they wrote", start.consistent(), start.firstProblem());
            // The premise the merge checks rest on. The process function rotates its registration order by
            // subtask index, so each database assigned its own ids, and a merge has to rewrite them. Agreeing
            // maps would make that rewrite an identity map and prove nothing.
            check(
                    "the subtasks disagree about which id belongs to which state",
                    distinctIdMaps(start.checkpoint) > 1,
                    idMapSummary(start.checkpoint));

            // ---------------- scale up 2 -> 4 ----------------
            // Each new subtask gets one handle and clones it, clipped by the projection range to the half of
            // that old range it now owns. Nothing is read key by key.

            Leg four = leg("parallelism 4", stateDir, checkpointDir, countsRoot, "p4", start.checkpoint, 4);
            check(
                    "scale-up 2 -> 4 kept every key's state",
                    four.continues(start),
                    describe(start.ranges) + " then " + describe(four.ranges));
            check(
                    "after the split every state still agrees with the record count",
                    four.consistent() && four.everyKeyObserved(),
                    four.firstProblem().isEmpty()
                            ? four.rounds() + " rounds of reads"
                            : four.firstProblem());
            check("the split kept each state's id", four.idsIntact(), four.idEvidence());

            // ---------------- scale down 4 -> 2 ----------------
            // Each surviving subtask inherits two of the old ranges, so one handle is cloned and the other is
            // scanned and copied with its state ids rewritten.

            Leg two = leg("parallelism 2", stateDir, checkpointDir, countsRoot, "p2b", four.checkpoint, 2);
            check(
                    "scale-down 4 -> 2 kept every key's state",
                    two.continues(four),
                    describe(four.ranges) + " then " + describe(two.ranges));
            check(
                    "after the merge every state still agrees with the record count",
                    two.consistent() && two.everyKeyObserved(),
                    two.firstProblem().isEmpty()
                            ? two.rounds() + " rounds of reads"
                            : two.firstProblem());
            check("the merged state ids point at the right states", two.idsIntact(), two.idEvidence());

            // ---------------- scale down 2 -> 1 ----------------
            // Every key group in the job now lands on one subtask, so it clones one handle and copies the
            // whole of the other.

            // The merge that does real translation work. A restored subtask inherits its base handle's map,
            // so the 4 -> 2 merge joined two subtasks that had both inherited the same map from one p2 handle,
            // and its id rewrite was an identity map. Here the one surviving subtask takes both p2 lineages,
            // which still disagree, so the rewrite has to actually change ids.
            check(
                    "the two handles about to be merged still disagree about the ids",
                    distinctIdMaps(two.checkpoint) > 1,
                    idMapSummary(two.checkpoint));

            Leg one = leg("parallelism 1", stateDir, checkpointDir, countsRoot, "p1", two.checkpoint, 1);
            check(
                    "scale-down 2 -> 1 kept every key's state",
                    one.continues(two),
                    describe(two.ranges) + " then " + describe(one.ranges));
            check(
                    "one subtask holding the whole keyspace reads it all back consistently",
                    one.consistent() && one.everyKeyObserved(),
                    one.firstProblem().isEmpty()
                            ? one.rounds() + " rounds of reads"
                            : one.firstProblem());
            check(
                    "the twice-merged state ids still point at the right states",
                    one.idsIntact(),
                    one.idEvidence());

        } finally {
            deleteRecursively(stateDir);
            deleteRecursively(checkpointDir);
            deleteRecursively(countsRoot);
        }

        System.out.println();
        System.out.println(
                SlateDbBackendJobTest.ok
                        ? "RESULT: PASS - state survived a scale-up and two scale-downs, state ids and all"
                        : "RESULT: FAIL");
        if (!SlateDbBackendJobTest.ok) {
            System.exit(1);
        }
    }

    /** How many different name-to-id maps the subtasks in a checkpoint wrote. */
    private static int distinctIdMaps(File checkpoint) throws Exception {
        Set<Map<String, Integer>> distinct = new LinkedHashSet<>(stateIdMaps(checkpoint));
        return distinct.size();
    }

    /** The distinct maps, as text, so a failure says what the ids actually were. */
    private static String idMapSummary(File checkpoint) throws Exception {
        List<Map<String, Integer>> maps = stateIdMaps(checkpoint);
        Set<Map<String, Integer>> distinct = new LinkedHashSet<>(maps);
        StringBuilder sb =
                new StringBuilder(maps.size() + " handles, " + distinct.size() + " distinct: ");
        boolean first = true;
        for (Map<String, Integer> map : distinct) {
            sb.append(first ? "" : " vs ").append(new java.util.TreeMap<>(map));
            first = false;
        }
        return sb.toString();
    }

    /** Runs one leg of the job and reads back what it wrote. */
    private static Leg leg(
            String label,
            File stateDir,
            File checkpointDir,
            File countsRoot,
            String name,
            File restoreFrom,
            int parallelism)
            throws Exception {
        File counts = new File(countsRoot, name);
        counts.mkdirs();
        System.out.println(
                "--- "
                        + label
                        + (restoreFrom == null ? " (fresh)" : " restoring from " + restoreFrom.getName()));

        JobID jobId =
                runUntilCheckpoint(
                        stateDir,
                        checkpointDir,
                        counts,
                        restoreFrom == null ? null : restoreFrom.getAbsolutePath(),
                        parallelism,
                        RESCALE_KEYS,
                        RUN_MS);

        File checkpoint = findLatestCheckpoint(checkpointDir, jobId);
        if (checkpoint == null) {
            throw new IllegalStateException("no checkpoint from " + label);
        }
        Leg leg = new Leg(counts, checkpoint);
        System.out.println("    counts: " + describe(leg.ranges));
        return leg;
    }

    /** What one leg produced. */
    private static final class Leg {

        final long[][] ranges;
        final File checkpoint;
        final List<List<Map<String, String>>> perKey = new ArrayList<>();

        Leg(File counts, File checkpoint) throws Exception {
            this.checkpoint = checkpoint;
            this.ranges = new long[RESCALE_KEYS][];
            for (int k = 0; k < RESCALE_KEYS; k++) {
                java.nio.file.Path file = new File(counts, "key-" + k).toPath();
                if (Files.exists(file)) {
                    String[] parts = Files.readString(file).trim().split(" ");
                    ranges[k] =
                            new long[] {Long.parseLong(parts[0]), Long.parseLong(parts[1])};
                } else {
                    ranges[k] = new long[] {0, 0};
                }
                perKey.add(observations(counts, "key-" + k));
            }
        }

        boolean startsAtOne() {
            for (long[] range : ranges) {
                if (range[0] != 1 || range[1] <= 1) {
                    return false;
                }
            }
            return true;
        }

        /** Every key got far enough to run at least one round of reads. */
        boolean everyKeyObserved() {
            return perKey.stream().noneMatch(List::isEmpty);
        }

        int rounds() {
            return perKey.stream().mapToInt(List::size).sum();
        }

        boolean consistent() {
            return firstProblem().isEmpty();
        }

        String firstProblem() {
            for (int k = 0; k < RESCALE_KEYS; k++) {
                String problem = disagreement(perKey.get(k));
                if (!problem.isEmpty()) {
                    return "key-" + k + ": " + problem;
                }
            }
            return "";
        }

        /** Every key picked up above where the previous leg left it, and went further. */
        boolean continues(Leg previous) {
            for (int k = 0; k < RESCALE_KEYS; k++) {
                if (ranges[k][0] <= 1 || ranges[k][1] <= previous.ranges[k][1]) {
                    return false;
                }
            }
            return true;
        }

        /**
         * Whether a merged key's states are still telling the same story.
         *
         * <p>This is what a crossed state id shows up as. Every state was written by the same counter, so the
         * map's sum, the reducing total, and the aggregating mean all have to agree with the value state's n on
         * the first round after the restore. A key whose map was filed under another state's id reads back
         * empty; a key that adopted another state's bytes reads back a number from a different key's history.
         * Either way the first round disagrees, and it disagrees on data that could only have come through the
         * copy path.
         */
        boolean idsIntact() {
            for (List<Map<String, String>> all : perKey) {
                if (all.isEmpty()) {
                    return false;
                }
                Map<String, String> first = all.get(0);
                long n = lng(first, "n");
                if (n <= OBSERVE_EVERY) {
                    // The counter restarted, so nothing came across and the id question does not arise.
                    return false;
                }
                if (lng(first, "sum") != n || lng(first, "total") != n) {
                    return false;
                }
                if (lng(first, "listSize") <= 1 || lng(first, "listLast") != n) {
                    return false;
                }
                if (lng(first, "ttlLongAge") <= 0) {
                    return false;
                }
            }
            return true;
        }

        String idEvidence() {
            StringBuilder sb = new StringBuilder();
            for (int k = 0; k < RESCALE_KEYS; k++) {
                List<Map<String, String>> all = perKey.get(k);
                sb.append(k == 0 ? "" : ", ").append("key-").append(k).append(": ");
                if (all.isEmpty()) {
                    sb.append("no rounds");
                    continue;
                }
                Map<String, String> first = all.get(0);
                sb.append("n=")
                        .append(first.get("n"))
                        .append(" sum=")
                        .append(first.get("sum"))
                        .append(" total=")
                        .append(first.get("total"))
                        .append(" list=")
                        .append(first.get("listSize"));
            }
            return sb.toString();
        }
    }
}
