package io.slatedb.flink.state;

import org.apache.flink.api.common.JobID;
import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.v2.AggregatingState;
import org.apache.flink.api.common.state.v2.AggregatingStateDescriptor;
import org.apache.flink.api.common.state.v2.ListState;
import org.apache.flink.api.common.state.v2.ListStateDescriptor;
import org.apache.flink.api.common.state.v2.MapState;
import org.apache.flink.api.common.state.v2.MapStateDescriptor;
import org.apache.flink.api.common.state.v2.ReducingState;
import org.apache.flink.api.common.state.v2.ReducingStateDescriptor;
import org.apache.flink.api.common.state.v2.StateFuture;
import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.state.v2.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.RecoveryClaimMode;
import org.apache.flink.core.state.StateFutureUtils;
import org.apache.flink.runtime.checkpoint.Checkpoints;
import org.apache.flink.runtime.checkpoint.OperatorState;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.runtime.checkpoint.metadata.CheckpointMetadata;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.Collector;

import java.io.DataInputStream;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * Runs a real Flink job on a MiniCluster with keyed state in SlateDB, checkpoints it, then restores from
 * that checkpoint into a second job and checks the state continued rather than restarted.
 *
 * <p>Two legs, because each proves something the other cannot.
 *
 * <p>Leg one is a running job. What it exercises: the backend loads by class name, the async execution
 * controller hands batches to the SlateDB executor, keys encode and read back, and a checkpoint completes
 * with the JobManager accepting the state handle. That last part is the one worth watching, because Flink's
 * metadata serializer switches on a fixed set of handle types and rejects anything else. A bespoke handle
 * class would checkpoint on the TaskManager and then fail on the JobManager.
 *
 * <p>Leg two restores. The counters pick up above where they left off, which can only happen if the clone
 * from the pinned checkpoint actually carried the bytes across, with the same key encoding, into the same
 * key groups.
 *
 * <p>All five state types run at once: value, map, reducing, aggregating, and list. They are tied together
 * by arithmetic, so one of them losing or garbling a write shows up as a mismatch rather than as a plausible
 * number. After the n-th record for a key: the value state holds n, the map's values sum to n, the reducing
 * state holds n, and the aggregating state holds the mean of 1..n. The map is scanned three ways every 25
 * records, so entries, keys, and values all have to agree on how many there are, and with 150 buckets the
 * scan crosses the 128-entry page limit and exercises the iterator continuation.
 *
 * <p>Two more value states carry a TTL, one with a 60 ms lifetime and one with an hour. The short one has to
 * come back empty most rounds and must never come back stale; the long one has to survive the whole run and
 * the restore, with the age it reports proving its write timestamp crossed the checkpoint rather than being
 * reset.
 *
 * <p>Async is on via {@code enableAsyncState()}. Without it the job would not run at all, in the wrong
 * path or the right one: {@code createKeyedStateBackend} throws, so a keyed operator that never enables
 * async state fails at deployment (pinned as a permanent check in {@code SlateDbPinnedLimitsTest}).
 *
 * <p>Needs JDK 22+ and the SlateDB native library on {@code java.library.path}:
 *
 * <pre>
 * mvn -o test-compile
 * java --enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native \
 *      -cp "target/classes:target/test-classes:$(cat cp.txt)" \
 *      io.slatedb.flink.state.SlateDbBackendJobTest
 * </pre>
 */
public class SlateDbBackendJobTest {

    /** Three keys, one record each per generator step. */
    static final int KEYS = 3;

    /**
     * How many states the process function registers: the five types, plus two TTL value states.
     *
     * <p>Each gets its own id in the checkpointed map, so this is also what a restored handle has to name.
     */
    static final int STATES = 7;

    /**
     * Distinct map keys per Flink key. Above 128 on purpose: a scan returns at most 128 entries per page,
     * so anything larger forces the iterator to ask for a second one.
     */
    private static final int BUCKETS = 150;

    /** How often the full set of reads runs. Every record would spend all its time scanning. */
    static final int OBSERVE_EVERY = 25;

    /** How many past observations the list state keeps. */
    private static final int LIST_WINDOW = 5;

    /**
     * Lifetime of the short-lived TTL state. Well under the gap between two observation rounds at the rate
     * this job runs, so anything written one round ago is usually gone by the next.
     */
    private static final long TTL_SHORT_MS = 60;

    /** Lifetime of the long-lived TTL state. Longer than the whole test, so it must never expire. */
    private static final Duration TTL_LONG = Duration.ofHours(1);

    /**
     * How many observation rounds a short-TTL value is allowed to survive.
     *
     * <p>Slack, not a measurement. At this rate a round is tens of milliseconds and the lifetime is 60 ms, so
     * one round is the normal answer and two is possible under a burst. Three rounds means the value outlived
     * its lifetime several times over.
     */
    private static final int TTL_SHORT_MAX_ROUNDS = 3;

    static boolean ok = true;

    static void check(String name, boolean condition, String detail) {
        System.out.println(
                (condition ? "  [PASS] " : "  [FAIL] ")
                        + name
                        + (detail.isEmpty() ? "" : " - " + detail));
        if (!condition) {
            ok = false;
        }
    }

    // ------------------------------------------------------------------------
    //  the job
    // ------------------------------------------------------------------------

    /** Running mean, as (sum, count). An accumulator type distinct from the result, which is the point. */
    public static class RunningMean implements AggregateFunction<Long, Tuple2<Long, Long>, Double> {

        @Override
        public Tuple2<Long, Long> createAccumulator() {
            return Tuple2.of(0L, 0L);
        }

        @Override
        public Tuple2<Long, Long> add(Long value, Tuple2<Long, Long> acc) {
            return Tuple2.of(acc.f0 + value, acc.f1 + 1L);
        }

        @Override
        public Double getResult(Tuple2<Long, Long> acc) {
            return acc.f1 == 0L ? 0.0 : (double) acc.f0 / acc.f1;
        }

        @Override
        public Tuple2<Long, Long> merge(Tuple2<Long, Long> a, Tuple2<Long, Long> b) {
            return Tuple2.of(a.f0 + b.f0, a.f1 + b.f1);
        }
    }

    /** Keeps the same count in five kinds of state and writes down what it reads back. */
    public static class TrackPerKey extends KeyedProcessFunction<String, String, String> {

        private static final String PROBE_A = "probe-a";
        private static final String PROBE_B = "probe-b";

        private final String outputDir;

        /**
         * How far to rotate the registration order, on top of the subtask index.
         *
         * <p>A restored job passes 1, so every subtask registers its states in a different order than the run
         * that wrote the data. Nothing but the checkpointed name-to-id map keeps the ids stable across that,
         * which is the whole reason the map is in the checkpoint.
         */
        private final int extraShift;

        private transient ValueState<Long> count;
        private transient MapState<String, Long> buckets;
        private transient ReducingState<Long> total;
        private transient AggregatingState<Long, Double> mean;
        private transient ListState<Long> recent;
        private transient ValueState<Long> ttlShort;
        private transient ValueState<Long> ttlLong;

        TrackPerKey(String outputDir, int extraShift) {
            this.outputDir = outputDir;
            this.extraShift = extraShift;
        }

        @Override
        public void open(OpenContext ctx) {
            // The v2 descriptors are what put this on the async path. RuntimeContext carries a v1 overload
            // of every one of these accessors, and passing a v1 descriptor would silently use the adaptor.
            List<Runnable> registrations =
                    List.of(
                            () ->
                                    count =
                                            getRuntimeContext()
                                                    .getState(
                                                            new ValueStateDescriptor<>(
                                                                    "count", Types.LONG)),
                            () ->
                                    buckets =
                                            getRuntimeContext()
                                                    .getMapState(
                                                            new MapStateDescriptor<>(
                                                                    "buckets",
                                                                    Types.STRING,
                                                                    Types.LONG)),
                            () ->
                                    total =
                                            getRuntimeContext()
                                                    .getReducingState(
                                                            new ReducingStateDescriptor<>(
                                                                    "total", Long::sum, Types.LONG)),
                            () ->
                                    mean =
                                            getRuntimeContext()
                                                    .getAggregatingState(
                                                            new AggregatingStateDescriptor<
                                                                    Long, Tuple2<Long, Long>, Double>(
                                                                    "mean",
                                                                    new RunningMean(),
                                                                    Types.TUPLE(
                                                                            Types.LONG,
                                                                            Types.LONG))),
                            () ->
                                    recent =
                                            getRuntimeContext()
                                                    .getListState(
                                                            new ListStateDescriptor<>(
                                                                    "recent", Types.LONG)),
                            // Two lifetimes, so both sides of expiry get exercised by the same code. Each
                            // holds the wall clock at the moment it was written, which is what lets the
                            // checks measure how old a value was when it came back instead of guessing at
                            // the interval between rounds.
                            () -> ttlShort = ttlState("ttl-short", Duration.ofMillis(TTL_SHORT_MS)),
                            () -> ttlLong = ttlState("ttl-long", TTL_LONG));

            // The order is rotated by subtask index, and again by extraShift on a restored run. Both matter.
            //
            // On a fresh database a state's id comes from the order it registered in, so rotating by subtask
            // gives every subtask's database its own name-to-id map, and a scale-down that merges two of them
            // has to rewrite ids as it copies. Register in the same order everywhere and that rewrite is an
            // identity map, which a broken one would also pass.
            //
            // extraShift changes the order between runs, so the restored job asks for its states in an order
            // that would produce different ids than the data on disk carries. Only the checkpointed map keeps
            // them pointing at the right bytes.
            int shift =
                    (getRuntimeContext().getTaskInfo().getIndexOfThisSubtask() + extraShift)
                            % registrations.size();
            for (int i = 0; i < registrations.size(); i++) {
                registrations.get((i + shift) % registrations.size()).run();
            }
        }

        /** A value state with a lifetime, holding the wall clock at the moment it was written. */
        private ValueState<Long> ttlState(String name, Duration lifetime) {
            ValueStateDescriptor<Long> desc = new ValueStateDescriptor<>(name, Types.LONG);
            desc.enableTimeToLive(ttlOf(lifetime));
            return getRuntimeContext().getState(desc);
        }

        /**
         * TTL config the v2 state path accepts.
         *
         * <p>The compaction-filter cleanup strategy is the only one {@code TtlStateFactory} allows in state
         * v2; it rejects full-snapshot and incremental cleanup outright. This backend registers no such
         * filter, so nothing sweeps expired values in the background and they are dropped when read. That is
         * correct, just not thrifty: an expired value keeps its bytes until compaction happens to drop them.
         */
        private static StateTtlConfig ttlOf(Duration lifetime) {
            return StateTtlConfig.newBuilder(lifetime)
                    .updateTtlOnCreateAndWrite()
                    .neverReturnExpired()
                    .cleanupInRocksdbCompactFilter(1000)
                    .build();
        }

        @Override
        public void processElement(String value, Context ctx, Collector<String> out) {
            // Every step is chained rather than fired off together. Requests issued in one callback land in
            // the same batch, and the executor runs all reads before all writes, so a get issued next to a
            // put would see the value from before the put. Chaining puts each step in a later batch.
            count.asyncValue()
                    .thenCompose(
                            current -> {
                                long n = (current == null ? 0L : current) + 1L;
                                // Written to disk rather than collected. A job that gets cancelled
                                // mid-stream cannot deliver anything through collectAsync, and the
                                // interesting numbers are the first and last count each key reached.
                                record(outputDir, value, n);
                                return count.asyncUpdate(n).thenApply(ignored -> n);
                            })
                    .thenCompose(n -> total.asyncAdd(1L).thenApply(ignored -> n))
                    .thenCompose(n -> mean.asyncAdd(n).thenApply(ignored -> n))
                    .thenCompose(
                            n -> {
                                String bucket = bucketFor(n);
                                return buckets.asyncGet(bucket)
                                        .thenCompose(
                                                old ->
                                                        buckets.asyncPut(
                                                                bucket,
                                                                old == null ? 1L : old + 1L))
                                        .thenApply(ignored -> n);
                            })
                    .thenCompose(
                            n -> {
                                if (n % OBSERVE_EVERY != 0) {
                                    return StateFutureUtils.<Void>completedVoidFuture();
                                }
                                return observe(value, n);
                            });
        }

        /**
         * Bucket for the n-th record. Zero-padded so byte order matches numeric order, which is not
         * required for correctness but makes a scan's output readable when one of these checks fails.
         */
        private static String bucketFor(long n) {
            return String.format("b%04d", n % BUCKETS);
        }

        /**
         * Reads everything back and writes down what it saw.
         *
         * <p>The probe pair goes in and comes out again before the scans run, so it stays out of the sums.
         * That is deliberate: {@code asyncPutAll} and {@code asyncRemove} get exercised, and the scan proves
         * the remove really deleted rather than merely hiding.
         */
        private StateFuture<Void> observe(String key, long n) {
            Observation obs = new Observation(n);
            List<Long> window = new ArrayList<>();
            return buckets.asyncPutAll(Map.of(PROBE_A, 7L, PROBE_B, 9L))
                    .thenCompose(ignored -> buckets.asyncContains(PROBE_A))
                    .thenCompose(
                            present -> {
                                obs.probeIn = present;
                                return buckets.asyncGet(PROBE_B);
                            })
                    .thenCompose(
                            probeB -> {
                                obs.probeB = probeB == null ? -1L : probeB;
                                return buckets.asyncRemove(PROBE_A);
                            })
                    .thenCompose(ignored -> buckets.asyncRemove(PROBE_B))
                    .thenCompose(ignored -> buckets.asyncContains(PROBE_A))
                    .thenCompose(
                            present -> {
                                obs.probeOut = present;
                                return buckets.asyncIsEmpty();
                            })
                    .thenCompose(
                            empty -> {
                                obs.empty = empty;
                                return buckets.asyncEntries();
                            })
                    .thenCompose(
                            entries ->
                                    entries.onNext(
                                            entry -> {
                                                obs.sum += entry.getValue();
                                                obs.entries++;
                                            }))
                    .thenCompose(ignored -> buckets.asyncKeys())
                    // Block bodies, not `k -> obs.keys++`. StateIterator overloads onNext for a consumer
                    // and for a function, and an expression lambda matches both.
                    .thenCompose(
                            keys ->
                                    keys.onNext(
                                            k -> {
                                                obs.keys++;
                                            }))
                    .thenCompose(ignored -> buckets.asyncValues())
                    .thenCompose(
                            values ->
                                    values.onNext(
                                            v -> {
                                                obs.values++;
                                            }))
                    .thenCompose(ignored -> total.asyncGet())
                    .thenCompose(
                            t -> {
                                obs.total = t == null ? -1L : t;
                                return mean.asyncGet();
                            })
                    .thenCompose(
                            m -> {
                                obs.mean = m == null ? -1.0 : m;
                                return recent.asyncGet();
                            })
                    .thenCompose(
                            it ->
                                    it.onNext(
                                            v -> {
                                                window.add(v);
                                            }))
                    .thenCompose(
                            ignored -> {
                                window.add(n);
                                while (window.size() > LIST_WINDOW) {
                                    window.remove(0);
                                }
                                obs.listSize = window.size();
                                obs.listFirst = window.get(0);
                                obs.listLast = window.get(window.size() - 1);
                                return recent.asyncUpdate(window);
                            })
                    .thenCompose(ignored -> ttlShort.asyncValue())
                    .thenCompose(
                            stale -> {
                                // This one holds the record count it was written at, not a timestamp, so its
                                // age is measured in records. A wall clock read here would be measured in the
                                // callback, which runs a batch later than the read that TTL was evaluated
                                // against, and the difference is enough to look like a 60 ms value coming
                                // back at 66 ms.
                                obs.ttlShortAge = stale == null ? -1L : n - stale;
                                return ttlShort.asyncUpdate(n);
                            })
                    .thenCompose(ignored -> ttlLong.asyncValue())
                    .thenCompose(
                            fresh -> {
                                obs.ttlLongAge =
                                        fresh == null ? -1L : System.currentTimeMillis() - fresh;
                                // Only written once. Rewriting it every round would restart the clock and
                                // the value would never get old enough to prove anything.
                                return fresh == null
                                        ? ttlLong.asyncUpdate(System.currentTimeMillis())
                                        : StateFutureUtils.<Void>completedVoidFuture();
                            })
                    .thenAccept(ignored -> appendObservation(outputDir, key, obs.toLine()));
        }
    }

    /** One round of reads, as written to disk. */
    private static final class Observation {

        final long n;
        long sum;
        long entries;
        long keys;
        long values;
        long total = -1L;
        double mean = -1.0;
        int listSize;
        long listFirst = -1L;
        long listLast = -1L;
        boolean empty = true;
        boolean probeIn;
        /** True until the remove is seen to have worked, so a step that never ran fails the check. */
        boolean probeOut = true;
        long probeB = -1L;
        /** Milliseconds since the TTL value was written, or -1 when the read gave nothing back. */
        long ttlShortAge = Long.MIN_VALUE;
        long ttlLongAge = Long.MIN_VALUE;

        Observation(long n) {
            this.n = n;
        }

        String toLine() {
            return "n="
                    + n
                    + " sum="
                    + sum
                    + " entries="
                    + entries
                    + " keys="
                    + keys
                    + " values="
                    + values
                    + " empty="
                    + empty
                    + " total="
                    + total
                    + " mean="
                    + mean
                    + " listSize="
                    + listSize
                    + " listFirst="
                    + listFirst
                    + " listLast="
                    + listLast
                    + " probeIn="
                    + probeIn
                    + " probeB="
                    + probeB
                    + " probeOut="
                    + probeOut
                    + " ttlShortAge="
                    + ttlShortAge
                    + " ttlLongAge="
                    + ttlLongAge;
        }
    }

    // ------------------------------------------------------------------------
    //  what the job writes down
    // ------------------------------------------------------------------------

    /**
     * Keeps the lowest and highest count seen for a key, as {@code "<min> <max>"} in {@code <dir>/<key>}.
     *
     * <p>The minimum is what makes the restore check sharp. A job that lost its state counts from 1, so a
     * minimum above 1 can only come from state that survived.
     */
    private static synchronized void record(String dir, String key, long count) {
        try {
            java.nio.file.Path file = new File(dir, key).toPath();
            long min = count;
            long max = count;
            if (Files.exists(file)) {
                String[] parts = Files.readString(file).trim().split(" ");
                min = Math.min(min, Long.parseLong(parts[0]));
                max = Math.max(max, Long.parseLong(parts[1]));
            }
            Files.writeString(file, min + " " + max);
        } catch (Exception e) {
            throw new RuntimeException("Could not record count for " + key, e);
        }
    }

    /** Appends one observation line to {@code <dir>/<key>.obs}. */
    private static synchronized void appendObservation(String dir, String key, String line) {
        try {
            Files.writeString(
                    new File(dir, key + ".obs").toPath(),
                    line + "\n",
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (Exception e) {
            throw new RuntimeException("Could not record observation for " + key, e);
        }
    }

    /** The {min, max} pair recorded for every key, {0, 0} for one that never appeared. */
    static long[][] rangesFor(File dir) throws Exception {
        long[][] ranges = new long[KEYS][];
        for (int k = 0; k < KEYS; k++) {
            java.nio.file.Path file = new File(dir, "key-" + k).toPath();
            if (Files.exists(file)) {
                String[] parts = Files.readString(file).trim().split(" ");
                ranges[k] = new long[] {Long.parseLong(parts[0]), Long.parseLong(parts[1])};
            } else {
                ranges[k] = new long[] {0, 0};
            }
        }
        return ranges;
    }

    static String describe(long[][] ranges) {
        StringBuilder sb = new StringBuilder("[");
        for (int k = 0; k < ranges.length; k++) {
            sb.append(k == 0 ? "" : ", ").append(ranges[k][0]).append("..").append(ranges[k][1]);
        }
        return sb.append("]").toString();
    }

    /** Observation lines for one key, oldest first. */
    static List<Map<String, String>> observations(File dir, String key) throws Exception {
        java.nio.file.Path file = new File(dir, key + ".obs").toPath();
        if (!Files.exists(file)) {
            return List.of();
        }
        List<Map<String, String>> all = new ArrayList<>();
        for (String line : Files.readAllLines(file)) {
            if (line.isBlank()) {
                continue;
            }
            Map<String, String> fields = new LinkedHashMap<>();
            for (String pair : line.trim().split(" ")) {
                int eq = pair.indexOf('=');
                fields.put(pair.substring(0, eq), pair.substring(eq + 1));
            }
            all.add(fields);
        }
        all.sort(Comparator.comparingLong(f -> Long.parseLong(f.get("n"))));
        return all;
    }

    static long lng(Map<String, String> obs, String field) {
        return Long.parseLong(obs.get(field));
    }

    /**
     * The first thing in these observations that does not add up, or "" if they all do.
     *
     * <p>Every field is pinned to n, the count the value state was holding when the round ran. That is what
     * makes the checks worth running: a map write that landed under the wrong key, a reducing add that got
     * applied twice, or a scan that missed a page all come out as a number that disagrees with n.
     */
    static String disagreement(List<Map<String, String>> all) {
        for (Map<String, String> obs : all) {
            long n = lng(obs, "n");
            long entries = lng(obs, "entries");
            String at = " at n=" + n;
            if (lng(obs, "sum") != n) {
                return "map values sum to " + obs.get("sum") + at;
            }
            if (entries != Math.min(n, BUCKETS)) {
                return "map holds " + entries + " entries, expected " + Math.min(n, BUCKETS) + at;
            }
            if (lng(obs, "keys") != entries) {
                return "keys scan saw " + obs.get("keys") + " of " + entries + " entries" + at;
            }
            if (lng(obs, "values") != entries) {
                return "values scan saw " + obs.get("values") + " of " + entries + " entries" + at;
            }
            if (!"false".equals(obs.get("empty"))) {
                return "map reported itself empty" + at;
            }
            if (lng(obs, "total") != n) {
                return "reducing state holds " + obs.get("total") + at;
            }
            double expectedMean = (n + 1) / 2.0;
            if (Math.abs(Double.parseDouble(obs.get("mean")) - expectedMean) > 1e-6) {
                return "aggregating state holds " + obs.get("mean") + ", expected " + expectedMean + at;
            }
            if (lng(obs, "listSize") < 1 || lng(obs, "listSize") > LIST_WINDOW) {
                return "list holds " + obs.get("listSize") + " elements" + at;
            }
            if (lng(obs, "listLast") != n) {
                return "list ends at " + obs.get("listLast") + at;
            }
            if (!"true".equals(obs.get("probeIn"))) {
                return "putAll did not land" + at;
            }
            if (lng(obs, "probeB") != 9L) {
                return "putAll wrote " + obs.get("probeB") + " where 9 was expected" + at;
            }
            if (!"false".equals(obs.get("probeOut"))) {
                return "remove left the probe behind" + at;
            }
            // A short-TTL value either expired, in which case the read gave nothing, or it came back from a
            // recent round. Its age is in records, so this bound is rounds rather than milliseconds: coming
            // back from many rounds ago means expiry never happened.
            long shortAge = lng(obs, "ttlShortAge");
            if (shortAge > (long) TTL_SHORT_MAX_ROUNDS * OBSERVE_EVERY) {
                return "expired value came back " + shortAge + " records later" + at;
            }
            // The long-TTL value is written once and never rewritten, so past the first round it is always
            // there. A -1 means it went missing while its lifetime had hours left.
            long longAge = lng(obs, "ttlLongAge");
            if (longAge < 0 && n > OBSERVE_EVERY) {
                return "long-lived TTL value disappeared" + at;
            }
            if (longAge >= TTL_LONG.toMillis()) {
                return "long-lived TTL value came back at age " + longAge + " ms" + at;
            }
        }
        return "";
    }

    /**
     * How many of these rounds saw the short-TTL value expire.
     *
     * <p>Counted rather than asserted per round. Expiry depends on how much wall time passed between two
     * rounds, and a run where the operator went through two rounds inside the 60 ms lifetime would see the
     * value survive. So the shape of the check is "expiry happened", not "expiry happened every time".
     *
     * <p>The first round of leg one is skipped. Nothing had written the value yet, so its absence there says
     * nothing about expiry.
     */
    private static long expiredRounds(List<Map<String, String>> all) {
        return all.stream()
                .filter(obs -> lng(obs, "n") > OBSERVE_EVERY)
                .filter(obs -> lng(obs, "ttlShortAge") < 0)
                .count();
    }

    // ------------------------------------------------------------------------
    //  the checks
    // ------------------------------------------------------------------------

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: real job on a MiniCluster ===");
        System.out.println("Runtime Java: " + System.getProperty("java.version"));

        File stateDir = Files.createTempDirectory("slatedb-job-state").toFile();
        File checkpointDir = Files.createTempDirectory("slatedb-job-cp").toFile();
        File countsRoot = Files.createTempDirectory("slatedb-job-counts").toFile();
        File legOneCounts = new File(countsRoot, "leg1");
        File legTwoCounts = new File(countsRoot, "leg2");
        legOneCounts.mkdirs();
        legTwoCounts.mkdirs();
        System.out.println("SlateDB state: " + stateDir);
        System.out.println("Checkpoints:   " + checkpointDir);

        try {
            // ---------------- leg one: run and checkpoint ----------------

            JobID firstJob = runUntilCheckpoint(stateDir, checkpointDir, legOneCounts, null);

            long[][] legOne = rangesFor(legOneCounts);
            System.out.println("Leg one counts (min..max per key): " + describe(legOne));

            boolean allKeysCounted = true;
            for (long[] range : legOne) {
                allKeysCounted &= range[0] == 1 && range[1] > 1;
            }
            check(
                    "every key counted up from 1 in SlateDB-backed value state",
                    allKeysCounted,
                    describe(legOne));

            long dbCount = countManifestDirs(stateDir);
            check(
                    "one SlateDB database per subtask under the state root",
                    dbCount == 2,
                    dbCount + " manifest directories");

            int rounds = 0;
            long widestScan = 0;
            long expired = 0;
            String legOneDisagreement = "";
            for (int k = 0; k < KEYS; k++) {
                List<Map<String, String>> all = observations(legOneCounts, "key-" + k);
                rounds += all.size();
                expired += expiredRounds(all);
                for (Map<String, String> obs : all) {
                    widestScan = Math.max(widestScan, lng(obs, "entries"));
                }
                if (legOneDisagreement.isEmpty()) {
                    legOneDisagreement = disagreement(all);
                }
            }
            check(
                    "map, reducing, aggregating and list state all agree with the record count",
                    rounds > 0 && legOneDisagreement.isEmpty(),
                    rounds
                            + " rounds of reads"
                            + (legOneDisagreement.isEmpty() ? "" : ", " + legOneDisagreement));
            check(
                    "a map scan crossed the 128-entry page limit, so the iterator asked for more",
                    widestScan > 128,
                    "widest scan returned " + widestScan + " entries");
            // Both halves have to hold. Expiry that never fires would pass a check on the long-lived value
            // alone, and expiry that fires on everything would pass a check on the short-lived one alone.
            check(
                    "TTL dropped the short-lived value and kept the long-lived one",
                    expired > 0 && legOneDisagreement.isEmpty(),
                    expired + " of " + rounds + " rounds read an expired value back as empty");

            File latestCheckpoint = findLatestCheckpoint(checkpointDir, firstJob);
            check(
                    "checkpoint metadata written, so the JobManager accepted the handle",
                    latestCheckpoint != null,
                    latestCheckpoint == null ? "none found" : latestCheckpoint.getName());
            if (latestCheckpoint == null) {
                throw new IllegalStateException("no checkpoint to restore from");
            }

            inspectHandles(latestCheckpoint);

            // ---------------- leg two: restore and continue ----------------

            System.out.println("Restoring from " + latestCheckpoint);
            runUntilCheckpoint(
                    stateDir, checkpointDir, legTwoCounts, latestCheckpoint.getAbsolutePath());

            long[][] legTwo = rangesFor(legTwoCounts);
            System.out.println("Leg two counts (min..max per key): " + describe(legTwo));

            // The sharp check. A restore that lost the state starts each key at 1 again. Every key here
            // has to open above 1, and above where a checkpoint could plausibly have been taken.
            boolean continued = true;
            for (int k = 0; k < KEYS; k++) {
                continued &= legTwo[k][0] > 1 && legTwo[k][1] > legOne[k][1];
            }
            check(
                    "restored job continued the counters instead of restarting them",
                    continued,
                    describe(legOne) + " then " + describe(legTwo));

            boolean carried = true;
            String legTwoDisagreement = "";
            StringBuilder firstRounds = new StringBuilder();
            for (int k = 0; k < KEYS; k++) {
                List<Map<String, String>> all = observations(legTwoCounts, "key-" + k);
                if (all.isEmpty()) {
                    carried = false;
                    firstRounds.append(" key-").append(k).append(": no rounds ran");
                    continue;
                }
                Map<String, String> first = all.get(0);
                // n above one round's worth means the counters were restored, and the per-round checks tie
                // every other state type to n. listSize above 1 is what proves the list itself came back:
                // a fresh list would hold exactly the one element this round just added. The long-TTL value
                // was written once in leg one, so an age past a second can only have come across the
                // restore, and it proves the TtlValue timestamp survived the round trip rather than being
                // rewritten as new.
                carried &=
                        lng(first, "n") > OBSERVE_EVERY
                                && lng(first, "listSize") > 1
                                && lng(first, "ttlLongAge") > 1000;
                firstRounds
                        .append(" key-")
                        .append(k)
                        .append(": n=")
                        .append(first.get("n"))
                        .append(" entries=")
                        .append(first.get("entries"))
                        .append(" list=")
                        .append(first.get("listFirst"))
                        .append("..")
                        .append(first.get("listLast"))
                        .append(" ttlAge=")
                        .append(first.get("ttlLongAge"));
                if (legTwoDisagreement.isEmpty()) {
                    legTwoDisagreement = disagreement(all);
                }
            }
            check(
                    "map, reducing, aggregating, list and TTL state all came back from the checkpoint",
                    carried,
                    firstRounds.toString().trim());
            check(
                    "the restored job's own reads stayed consistent",
                    legTwoDisagreement.isEmpty(),
                    legTwoDisagreement);

        } finally {
            deleteRecursively(stateDir);
            deleteRecursively(checkpointDir);
            deleteRecursively(countsRoot);
        }

        System.out.println();
        System.out.println(
                ok
                        ? "RESULT: PASS - a real Flink job kept keyed state in SlateDB, checkpointed it, and restored from it"
                        : "RESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    /**
     * Starts the job, waits for at least one checkpoint to land, then cancels.
     *
     * <p>The source is unbounded and rate-limited. A bounded source finishes before the first checkpoint
     * interval elapses, so there would be nothing to restore from; the rate limit keeps the run short
     * without making it finish on its own. The rate has to be high enough that each key passes 150 records
     * inside the run, since that is what fills the map past one scan page.
     */
    private static JobID runUntilCheckpoint(
            File stateDir, File checkpointDir, File countsDir, String restorePath) throws Exception {
        return runUntilCheckpoint(stateDir, checkpointDir, countsDir, restorePath, 2, KEYS, 3000);
    }

    /**
     * Same, with the knobs a rescale test needs: how many subtasks, how many keys, and how long to keep
     * running once the first checkpoint has landed.
     */
    static JobID runUntilCheckpoint(
            File stateDir,
            File checkpointDir,
            File countsDir,
            String restorePath,
            int parallelism,
            int keys,
            long extraRunMs)
            throws Exception {
        Configuration conf = new Configuration();
        conf.setString(
                StateBackendOptions.STATE_BACKEND.key(),
                SlateDbStateBackendFactory.class.getName());
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        // The store root is "/", so the DB path is the absolute path minus its leading slash. Same idiom
        // the e2e module uses, and the only shape the uniffi binding accepts for a file store.
        conf.setString(SlateDbOptions.ROOT_PATH.key(), stateDir.getAbsolutePath().substring(1));
        conf.setString(CheckpointingOptions.CHECKPOINT_STORAGE.key(), "filesystem");
        conf.setString(
                CheckpointingOptions.CHECKPOINTS_DIRECTORY.key(),
                "file://" + checkpointDir.getAbsolutePath());
        conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 5);
        // Cancelling is how this job ends, so checkpoints have to survive it.
        conf.set(
                CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        if (restorePath != null) {
            conf.set(StateRecoveryOptions.SAVEPOINT_PATH, restorePath);
            // CLAIM, because the backend answers false to supportsNoClaimRestoreMode. NO_CLAIM promises
            // Flink will not depend on artifacts it did not create, and a restore here is a clone from a
            // pinned SlateDB checkpoint that the previous job created. In NO_CLAIM mode Flink asks the
            // first checkpoint after a restore to be a forced full snapshot, which this backend refuses,
            // and every checkpoint fails with "does not support enforcing a full snapshot".
            conf.set(StateRecoveryOptions.RESTORE_MODE, RecoveryClaimMode.CLAIM);
        }

        StreamExecutionEnvironment env =
                StreamExecutionEnvironment.createLocalEnvironment(parallelism, conf);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);
        env.enableCheckpointing(300, CheckpointingMode.EXACTLY_ONCE);

        GeneratorFunction<Long, String> keyFor = i -> "key-" + (i % keys);
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(
                        keyFor, Long.MAX_VALUE, RateLimiterStrategy.perSecond(900), Types.STRING);

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "keys", Types.STRING)
                .keyBy(s -> s)
                .enableAsyncState()
                // A restored run rotates its registration order by one more step than the run that wrote the
                // data, so the ids it would assign on its own are wrong for every key already on disk.
                .process(
                        new TrackPerKey(countsDir.getAbsolutePath(), restorePath == null ? 0 : 1),
                        Types.STRING)
                .name("track-per-key")
                .uid("count-per-key")
                .sinkTo(new DiscardingSink<>());

        JobClient client = env.executeAsync("slatedb-count");
        JobID jobId = client.getJobID();

        // Wait for a completed checkpoint by watching for its directory. Polling the filesystem beats
        // polling the REST API here: the directory only appears once the metadata is written, which is
        // exactly the event that matters.
        long deadline = System.nanoTime() + java.time.Duration.ofSeconds(60).toNanos();
        File checkpoint = null;
        while (checkpoint == null && System.nanoTime() < deadline) {
            Thread.sleep(200);
            checkpoint = findLatestCheckpoint(checkpointDir, jobId);
        }
        // Keep going for a while after that, so the checkpoint being restored from is not the very first
        // one, and so the maps get past 150 entries.
        Thread.sleep(extraRunMs);

        client.cancel().get();
        return jobId;
    }

    /**
     * Counts {@code manifest} directories under the state root, one per database.
     *
     * <p>Walks by hand rather than with {@code Files.walk}, which throws if a file it already listed is gone
     * by the time it stats it. That happens here: the retained checkpoint keeps its own manifest alive, and
     * SlateDB deletes superseded ones as it goes.
     */
    static long countManifestDirs(File dir) {
        File[] children = dir.listFiles();
        if (children == null) {
            return 0;
        }
        long count = 0;
        for (File child : children) {
            if (!child.isDirectory()) {
                continue;
            }
            if (child.getName().equals("manifest")) {
                count++;
            } else {
                count += countManifestDirs(child);
            }
        }
        return count;
    }

    /**
     * Reads the checkpoint metadata back the way the JobManager does and looks at the keyed handles.
     *
     * <p>Checking what landed on disk matters because a handle can be wrong without failing anything. A
     * SlateDB handle is a path, a detached-checkpoint id, a key-group range, and the state-id map, a few
     * hundred bytes, and it has to come back out as a pointer this backend recognises. A handle carrying
     * state bytes would be orders of magnitude larger.
     */
    private static void inspectHandles(File checkpoint) throws Exception {
        CheckpointMetadata metadata = readMetadata(checkpoint);

        int keyedHandles = 0;
        int recognised = 0;
        int withStateIds = 0;
        long largest = 0;
        for (OperatorState operatorState : metadata.getOperatorStates()) {
            for (OperatorSubtaskState subtask : operatorState.getStates()) {
                for (KeyedStateHandle handle : subtask.getManagedKeyedState()) {
                    keyedHandles++;
                    largest = Math.max(largest, handle.getStateSize());
                    Optional<SlateDbCheckpointPointer> pointer =
                            SlateDbCheckpointPointer.fromKeyedStateHandle(handle);
                    if (pointer.isPresent()) {
                        recognised++;
                        if (pointer.get().stateIds().size() == STATES) {
                            withStateIds++;
                        }
                    }
                }
            }
        }

        check(
                "every keyed handle in the metadata reads back as a SlateDB pointer",
                keyedHandles > 0 && recognised == keyedHandles,
                recognised + " of " + keyedHandles + " handles");
        check(
                "each pointer carries every state's id, so a restore can keep them",
                keyedHandles > 0 && withStateIds == keyedHandles,
                withStateIds + " of " + keyedHandles + " handles name " + STATES + " states");
        check(
                "handles are pointers, not copies of the state",
                largest > 0 && largest < 4096,
                "largest keyed handle is " + largest + " bytes");
    }

    /** Loads checkpoint metadata off disk the way the JobManager does. */
    static CheckpointMetadata readMetadata(File checkpoint) throws Exception {
        try (DataInputStream in =
                new DataInputStream(Files.newInputStream(new File(checkpoint, "_metadata").toPath()))) {
            return Checkpoints.loadCheckpointMetadata(
                    in, SlateDbBackendJobTest.class.getClassLoader(), checkpoint.getAbsolutePath());
        }
    }

    /**
     * The state-name-to-id map each subtask wrote into the checkpoint, one entry per keyed handle.
     *
     * <p>What a rescale test wants out of this is whether the maps differ. Two subtasks that agree on every
     * id make the copy path's id rewrite an identity map, and an identity map hides a broken one.
     */
    static List<Map<String, Integer>> stateIdMaps(File checkpoint) throws Exception {
        List<Map<String, Integer>> maps = new ArrayList<>();
        for (OperatorState operatorState : readMetadata(checkpoint).getOperatorStates()) {
            for (OperatorSubtaskState subtask : operatorState.getStates()) {
                for (KeyedStateHandle handle : subtask.getManagedKeyedState()) {
                    SlateDbCheckpointPointer.fromKeyedStateHandle(handle)
                            .ifPresent(pointer -> maps.add(pointer.stateIds()));
                }
            }
        }
        return maps;
    }

    /** The highest-numbered {@code chk-N} directory holding a {@code _metadata} file for this job. */
    static File findLatestCheckpoint(File checkpointDir, JobID jobId) {
        File jobDir = new File(checkpointDir, jobId.toHexString());
        File[] checkpoints = jobDir.listFiles(f -> f.isDirectory() && f.getName().startsWith("chk-"));
        if (checkpoints == null) {
            return null;
        }
        return Stream.of(checkpoints)
                .filter(f -> new File(f, "_metadata").isFile())
                .max(Comparator.comparingInt(f -> Integer.parseInt(f.getName().substring(4))))
                .orElse(null);
    }

    static void deleteRecursively(File dir) {
        try (Stream<java.nio.file.Path> walk = Files.walk(dir.toPath())) {
            List<File> files =
                    walk.sorted(Comparator.reverseOrder()).map(java.nio.file.Path::toFile).toList();
            files.forEach(File::delete);
        } catch (Exception ignore) {
            // Temp cleanup is not one of the things being checked.
        }
    }
}
