package io.slatedb.flink.state;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;

import java.time.Duration;

/**
 * Config options for the SlateDB state backend. Defaults here are the PoC's own measured choices, not
 * SlateDB's: compression is on (README §16.22 measured 10.24x more bytes fetched with it off, which
 * lands on cold-restore latency), and checkpoint lifetime is unbounded so a retained Flink checkpoint
 * can't outlive the SlateDB detached checkpoint it points at (README §17.2).
 */
public class SlateDbOptions {

    /** Object-store URI the per-subtask DBs live under. A {@code file:///} path works for tests. */
    public static final ConfigOption<String> OBJECT_STORE_URI =
            ConfigOptions.key("state.backend.slatedb.object-store.uri")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Object store the state lives in, e.g. s3://bucket or file:///tmp/state. "
                                    + "Passed to ObjectStore.resolve.");

    /** Prefix inside the object store. One directory per job, one DB per subtask beneath it. */
    public static final ConfigOption<String> ROOT_PATH =
            ConfigOptions.key("state.backend.slatedb.root-path")
                    .stringType()
                    .defaultValue("flink-state")
                    .withDescription("Path prefix inside the object store for this job's DBs.");

    public static final ConfigOption<String> COMPRESSION_CODEC =
            ConfigOptions.key("state.backend.slatedb.compression-codec")
                    .stringType()
                    .defaultValue("Zstd")
                    .withDescription(
                            "SST compression codec. SlateDB's own default is None; this backend "
                                    + "defaults to Zstd because compression is self-describing per SST "
                                    + "and cold restores read far fewer bytes with it on.");

    /**
     * How many state reads the executor keeps in flight per batch. README §16.14 measured 43.9 us/op
     * serial against 10.3 us/op at 256 in flight, which is where this default comes from.
     */
    public static final ConfigOption<Integer> MAX_IN_FLIGHT_READS =
            ConfigOptions.key("state.backend.slatedb.executor.max-in-flight-reads")
                    .intType()
                    .defaultValue(256)
                    .withDescription("Concurrent SlateDB gets per batch of state requests.");

    public static final ConfigOption<Duration> CHECKPOINT_LIFETIME =
            ConfigOptions.key("state.backend.slatedb.checkpoint.lifetime")
                    .durationType()
                    .defaultValue(Duration.ZERO)
                    .withDescription(
                            "Lifetime of each SlateDB detached checkpoint. ZERO = unbounded. A finite "
                                    + "value must be at least 1 hour, and needs the refresh daemon "
                                    + "running or retained Flink checkpoints go stale.");

    /**
     * How often to push each pinned checkpoint's expiry forward, as a fraction of
     * {@link #CHECKPOINT_LIFETIME}; only used when the lifetime is finite. Default is a third, so two
     * refreshes can be missed before expiry, and each refresh is one manifest write against an
     * already-open database, cheap next to a retained checkpoint that can't be restored.
     */
    public static final ConfigOption<Double> CHECKPOINT_REFRESH_FRACTION =
            ConfigOptions.key("state.backend.slatedb.checkpoint.refresh-fraction")
                    .doubleType()
                    .defaultValue(0.33)
                    .withDescription(
                            "How much of checkpoint.lifetime may pass before the pinned SlateDB "
                                    + "checkpoints get their expiry pushed forward. Ignored when the "
                                    + "lifetime is unbounded.");

    /**
     * Whether to delete leftover {@code flink-cp-*} checkpoints on open (§15.7 phase 8): a subtask
     * unpins its old checkpoints when Flink confirms a newer one, and a kill between the pin and the
     * confirmation leaves one pinned with nothing pointing at it.
     */
    public static final ConfigOption<Boolean> CHECKPOINT_SWEEP_ORPHANS =
            ConfigOptions.key("state.backend.slatedb.checkpoint.sweep-orphans")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "On open, delete SlateDB checkpoints this backend pinned for Flink "
                                    + "checkpoints older than the one being restored. They are "
                                    + "unreachable, and a pinned checkpoint holds its SSTs against "
                                    + "compaction.");

    /**
     * Prefix for anything in SlateDB's own {@code Settings}; everything after it passes through as a
     * settings key with its value as JSON. See {@link SlateDbSettingsBuilder} for the quoting rules.
     *
     * <pre>
     * state.backend.slatedb.settings.l0_sst_size_bytes: 16777216
     * state.backend.slatedb.settings.flush_interval: "250ms"
     * </pre>
     */
    public static final String SETTINGS_PREFIX = "state.backend.slatedb.settings.";

    /** Timers on the heap, which is what phase 6 of the plan does. Kept as an option, not a claim. */
    public static final ConfigOption<Boolean> HEAP_TIMERS =
            ConfigOptions.key("state.backend.slatedb.timers.heap")
                    .booleanType()
                    .defaultValue(true)
                    .withDescription(
                            "Keep timers in a heap priority queue instead of in SlateDB. True is the "
                                    + "only implemented option today; it costs memory proportional to "
                                    + "the number of registered timers per subtask.");

    private SlateDbOptions() {}
}
