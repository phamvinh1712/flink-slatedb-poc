package io.slatedb.flink.state;

import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.state.AsyncKeyedStateBackend;
import org.apache.flink.runtime.state.CheckpointableKeyedStateBackend;
import org.apache.flink.runtime.state.ConfigurableStateBackend;
import org.apache.flink.runtime.state.DefaultOperatorStateBackendBuilder;
import org.apache.flink.runtime.state.OperatorStateBackend;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.util.TernaryBoolean;

import javax.annotation.Nullable;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * State backend that keeps keyed state in SlateDB, one DB per subtask, in an object store, on Flink's
 * async state path only (README §15.7). SlateDB reads cost milliseconds against a remote store, so
 * {@link #createAsyncKeyedStateBackend} does the real work while {@link #createKeyedStateBackend}
 * throws, failing an operator with no async path at deployment instead of running it slow. Registers
 * by class name since {@code StateBackendLoader} only hardcodes hashmap, rocksdb, and forst:
 * {@code state.backend.type: io.slatedb.flink.state.SlateDbStateBackendFactory}.
 */
public class SlateDbStateBackend implements ConfigurableStateBackend {

    private static final long serialVersionUID = 1L;

    static final String IDENTIFIER = "slatedb";

    private static final Duration MIN_FINITE_CHECKPOINT_LIFETIME = Duration.ofHours(1);

    /** Object-store URI. Null until {@link #configure} fills it in from job config. */
    @Nullable private final String objectStoreUri;

    private final String rootPath;
    private final String compressionCodec;
    private final int maxInFlightReads;
    private final long checkpointLifetimeMs;
    private final double checkpointRefreshFraction;
    private final boolean sweepOrphanedCheckpoints;
    private final TernaryBoolean heapTimers;

    /**
     * {@code state.checkpoints.num-retained}, a global Flink option. How many completed checkpoints
     * {@link SlateDbKeyedStateBackend#notifyCheckpointComplete} keeps pinned; savepoints are never
     * entered into that accounting (DESIGN-GAP-PLAN.md Phase 2).
     */
    private final int numRetainedCheckpoints;

    /**
     * SlateDB's own settings, from {@code state.backend.slatedb.settings.*}. Held as strings and applied
     * at open, since a {@code Settings} is a native handle and this object gets serialized to the
     * TaskManagers.
     */
    private final Map<String, String> slateSettings;

    /** Unconfigured instance, as produced by {@code new SlateDbStateBackend()} in user code. */
    public SlateDbStateBackend() {
        this.objectStoreUri = null;
        this.rootPath = SlateDbOptions.ROOT_PATH.defaultValue();
        this.compressionCodec = SlateDbOptions.COMPRESSION_CODEC.defaultValue();
        this.maxInFlightReads = SlateDbOptions.MAX_IN_FLIGHT_READS.defaultValue();
        this.checkpointLifetimeMs = SlateDbOptions.CHECKPOINT_LIFETIME.defaultValue().toMillis();
        this.checkpointRefreshFraction =
                SlateDbOptions.CHECKPOINT_REFRESH_FRACTION.defaultValue();
        this.sweepOrphanedCheckpoints = SlateDbOptions.CHECKPOINT_SWEEP_ORPHANS.defaultValue();
        this.slateSettings = Collections.emptyMap();
        this.heapTimers = TernaryBoolean.UNDEFINED;
        this.numRetainedCheckpoints = CheckpointingOptions.MAX_RETAINED_CHECKPOINTS.defaultValue();
    }

    /** Copy constructor used by {@link #configure}, which must not mutate the original. */
    private SlateDbStateBackend(SlateDbStateBackend original, ReadableConfig config) {
        this.objectStoreUri =
                config.getOptional(SlateDbOptions.OBJECT_STORE_URI).orElse(original.objectStoreUri);
        this.rootPath = config.getOptional(SlateDbOptions.ROOT_PATH).orElse(original.rootPath);
        this.compressionCodec =
                config.getOptional(SlateDbOptions.COMPRESSION_CODEC)
                        .orElse(original.compressionCodec);
        this.maxInFlightReads =
                config.getOptional(SlateDbOptions.MAX_IN_FLIGHT_READS)
                        .orElse(original.maxInFlightReads);
        this.checkpointLifetimeMs =
                config.getOptional(SlateDbOptions.CHECKPOINT_LIFETIME)
                        .map(Duration::toMillis)
                        .orElse(original.checkpointLifetimeMs);
        this.checkpointRefreshFraction =
                config.getOptional(SlateDbOptions.CHECKPOINT_REFRESH_FRACTION)
                        .orElse(original.checkpointRefreshFraction);
        this.sweepOrphanedCheckpoints =
                config.getOptional(SlateDbOptions.CHECKPOINT_SWEEP_ORPHANS)
                        .orElse(original.sweepOrphanedCheckpoints);
        this.numRetainedCheckpoints =
                config.getOptional(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS)
                        .orElse(original.numRetainedCheckpoints);
        Map<String, String> collected = SlateDbSettingsBuilder.collect(config);
        this.slateSettings =
                collected.isEmpty()
                        ? original.slateSettings
                        : Collections.unmodifiableMap(new TreeMap<>(collected));
        this.heapTimers =
                TernaryBoolean.fromBoxedBoolean(
                        config.getOptional(SlateDbOptions.HEAP_TIMERS).orElse(null))
                        .resolveUndefined(original.heapTimers.getOrDefault(true));

        if (this.maxInFlightReads < 1) {
            throw new IllegalConfigurationException(
                    SlateDbOptions.MAX_IN_FLIGHT_READS.key()
                            + " must be at least 1, got "
                            + this.maxInFlightReads);
        }
        if (this.checkpointLifetimeMs < 0) {
            throw new IllegalConfigurationException(
                    SlateDbOptions.CHECKPOINT_LIFETIME.key() + " must not be negative");
        }
        if (this.checkpointLifetimeMs > 0
                && this.checkpointLifetimeMs < MIN_FINITE_CHECKPOINT_LIFETIME.toMillis()) {
            throw new IllegalConfigurationException(
                    SlateDbOptions.CHECKPOINT_LIFETIME.key()
                            + " is "
                            + this.checkpointLifetimeMs
                            + " ms. A finite lifetime must be at least "
                            + MIN_FINITE_CHECKPOINT_LIFETIME.toHours()
                            + " hour, or a pin can expire between two checkpoints and garbage "
                            + "collection deletes a checkpoint that Flink still retains.");
        }
        if (this.checkpointRefreshFraction <= 0 || this.checkpointRefreshFraction >= 1) {
            // At or above 1 the refresh never fires before expiry, the leak this option prevents; at or
            // below 0 it fires on every checkpoint, a manifest write per barrier for nothing.
            throw new IllegalConfigurationException(
                    SlateDbOptions.CHECKPOINT_REFRESH_FRACTION.key()
                            + " must be between 0 and 1 exclusive, got "
                            + this.checkpointRefreshFraction);
        }
        if (!this.heapTimers.getOrDefault(true)) {
            throw new IllegalConfigurationException(
                    SlateDbOptions.HEAP_TIMERS.key()
                            + " can only be true today. SlateDB-backed timers are not implemented "
                            + "(README §15.7 phase 6).");
        }
        if (this.numRetainedCheckpoints < 1) {
            throw new IllegalConfigurationException(
                    CheckpointingOptions.MAX_RETAINED_CHECKPOINTS.key()
                            + " must be at least 1, got "
                            + this.numRetainedCheckpoints);
        }
        // Fails here, not at first state access: a misspelled settings key would otherwise surface as a
        // task failure after scheduling, and SlateDB accepts an unknown key silently, so it might never
        // fail at all.
        SlateDbSettingsBuilder.validate(this.compressionCodec, this.slateSettings);
    }

    @Override
    public SlateDbStateBackend configure(ReadableConfig config, ClassLoader classLoader)
            throws IllegalConfigurationException {
        return new SlateDbStateBackend(this, config);
    }

    @Override
    public boolean supportsAsyncKeyedStateBackend() {
        return true;
    }

    @Override
    public <K> AsyncKeyedStateBackend<K> createAsyncKeyedStateBackend(
            KeyedStateBackendParameters<K> parameters) throws Exception {
        checkNotNull(
                objectStoreUri,
                "%s is not set. The SlateDB backend has nowhere to put state.",
                SlateDbOptions.OBJECT_STORE_URI.key());

        String dbPath = dbPathFor(parameters);
        SlateDbKeyEncoder keyEncoder = new SlateDbKeyEncoder(parameters.getNumberOfKeyGroups());
        SlateDbResource resource =
                new SlateDbResource(
                        objectStoreUri,
                        dbPath,
                        parameters.getKeyGroupRange(),
                        parameters.getNumberOfKeyGroups(),
                        keyEncoder,
                        compressionCodec,
                        checkpointLifetimeMs,
                        slateSettings,
                        checkpointRefreshFraction,
                        sweepOrphanedCheckpoints,
                        numRetainedCheckpoints);

        boolean opened = false;
        try {
            resource.open(
                    parameters.getStateHandles(),
                    parameters.getKeySerializer(),
                    parameters.getEnv().getUserCodeClassLoader().asClassLoader());
            opened = true;
            SlateDbKeyedStateBackend<K> backend =
                    new SlateDbKeyedStateBackend<>(
                            resource,
                            keyEncoder,
                            parameters.getKeySerializer(),
                            parameters.getKeyGroupRange(),
                            parameters.getNumberOfKeyGroups(),
                            parameters.getEnv().getExecutionConfig(),
                            parameters.getTtlTimeProvider(),
                            maxInFlightReads,
                            numRetainedCheckpoints);
            // The recorder is live from the moment the database was built, so registering here loses
            // nothing. It has to happen after open() because the recorder belongs to the resource.
            SlateDbMetrics.register(
                    parameters.getMetricGroup(),
                    resource.getMetricsRecorder(),
                    backend::getStateExecutor);
            return backend;
        } finally {
            // A half-open database leaks its native handle and keeps the path locked, so a retry of the
            // same subtask can't open it.
            if (!opened) {
                resource.close();
            }
        }
    }

    /**
     * The base path one subtask's databases live under: {@code <root>/<job>/<operator>/<subtask>}; the
     * database itself sits one level below, in a generation directory {@link SlateDbResource} picks at
     * open. Attempt number is deliberately not part of this path, since a restarting attempt has to find
     * the generations its predecessors left, and Flink's attempt numbers restart from zero on a full job
     * restart anyway. The operator identifier is hashed, not used raw, since Flink's identifiers can be
     * long and contain characters an object store won't accept in a key.
     */
    private <K> String dbPathFor(KeyedStateBackendParameters<K> parameters) {
        int subtask = parameters.getEnv().getTaskInfo().getIndexOfThisSubtask();
        String operator =
                Integer.toHexString(parameters.getOperatorIdentifier().hashCode() & 0x7fffffff);
        return rootPath + "/" + parameters.getJobID() + "/op-" + operator + "/" + subtask;
    }

    /**
     * Not supported: {@code StateBackend} declares this abstract with no default. A synchronous backend
     * over an object store would block the task thread on every read; use the async path or use ForSt.
     */
    @Override
    public <K> CheckpointableKeyedStateBackend<K> createKeyedStateBackend(
            KeyedStateBackendParameters<K> parameters) {
        throw new UnsupportedOperationException(
                "The SlateDB state backend is async-only and requires Flink 2.0+ async state "
                        + "processing. The synchronous KeyedStateBackend path is not implemented "
                        + "because every state access would block the task thread on a remote read.");
    }

    /** Operator state stays on the heap, same as ForSt and RocksDB do. */
    @Override
    public OperatorStateBackend createOperatorStateBackend(
            OperatorStateBackendParameters parameters) throws Exception {
        final boolean asyncSnapshots = true;
        return new DefaultOperatorStateBackendBuilder(
                        parameters.getEnv().getUserCodeClassLoader().asClassLoader(),
                        parameters.getEnv().getExecutionConfig(),
                        asyncSnapshots,
                        parameters.getStateHandles(),
                        parameters.getCancelStreamRegistry())
                .build();
    }

    @Override
    public String getName() {
        return IDENTIFIER;
    }

    /**
     * Native only: a canonical savepoint would need a full key-by-key scan out of SlateDB into Flink's
     * portable format, which phase 7 doesn't do.
     */
    @Override
    public boolean supportsSavepointFormat(SavepointFormatType formatType) {
        return formatType == SavepointFormatType.NATIVE;
    }

    /**
     * False: restore clones from the source DB's detached checkpoint, so the restored job depends on
     * that checkpoint staying alive. NO_CLAIM promises the opposite, that Flink depends on nothing it
     * didn't create. A canonical savepoint import (MIGRATION-PLAN.md Phase 2) writes a fresh,
     * self-contained database and would not actually have this problem, but this flag is checked once
     * per backend instance with no way to ask "for which restore," so it stays false for every path,
     * canonical or not.
     *
     * <p>There is no restore-time message to extend here: {@code supportsNoClaimRestoreMode() ==
     * false} surfaces only through {@code StreamTask.checkForcedFullSnapshotSupport}'s own hardcoded
     * {@code IllegalStateException}, thrown at the first forced-full checkpoint after a NO_CLAIM
     * restore, not at restore time, and built from a fixed template with no backend-overridable
     * reason string. Claim mode itself is invisible here too: neither {@code
     * KeyedStateBackendParameters} nor {@code Environment} carries it, since it is a
     * JobManager/CheckpointCoordinator-side concept ({@code CheckpointCoordinator} switches on it for
     * checkpoint-ownership bookkeeping) that never reaches a state backend's own restore code
     * (confirmed by reading both interfaces and {@code CheckpointCoordinator}, flink-runtime 2.3.0). A
     * NO_CLAIM canonical restore therefore still fails, just later than restore itself and with a
     * message this backend has no hook to change.
     */
    @Override
    public boolean supportsNoClaimRestoreMode() {
        return false;
    }

    /**
     * False: SlateDB's block cache and write buffers are sized by its own settings and allocated
     * outside the JVM heap, so Flink's managed-memory accounting doesn't apply.
     */
    @Override
    public boolean useManagedMemory() {
        return false;
    }

    // Accessors below exist for the phase-2 builder and for tests.

    @Nullable
    public String getObjectStoreUri() {
        return objectStoreUri;
    }

    public String getRootPath() {
        return rootPath;
    }

    public String getCompressionCodec() {
        return compressionCodec;
    }

    public int getMaxInFlightReads() {
        return maxInFlightReads;
    }

    public long getCheckpointLifetimeMs() {
        return checkpointLifetimeMs;
    }

    public double getCheckpointRefreshFraction() {
        return checkpointRefreshFraction;
    }

    public boolean isSweepOrphanedCheckpoints() {
        return sweepOrphanedCheckpoints;
    }

    /** The {@code settings.*} passthrough, keyed by SlateDB settings name. */
    public Map<String, String> getSlateSettings() {
        return slateSettings;
    }

    @Override
    public String toString() {
        return "SlateDbStateBackend{objectStoreUri="
                + objectStoreUri
                + ", rootPath="
                + rootPath
                + ", compressionCodec="
                + compressionCodec
                + ", maxInFlightReads="
                + maxInFlightReads
                + ", checkpointLifetimeMs="
                + checkpointLifetimeMs
                + ", checkpointRefreshFraction="
                + checkpointRefreshFraction
                + ", sweepOrphanedCheckpoints="
                + sweepOrphanedCheckpoints
                + ", numRetainedCheckpoints="
                + numRetainedCheckpoints
                + ", slateSettings="
                + slateSettings
                + "}";
    }
}
