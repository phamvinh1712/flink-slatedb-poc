package io.slatedb.flink.state;

import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.util.FlinkRuntimeException;

import io.slatedb.uniffi.Admin;
import io.slatedb.uniffi.AdminBuilder;
import io.slatedb.uniffi.Checkpoint;
import io.slatedb.uniffi.CheckpointCreateResult;
import io.slatedb.uniffi.CheckpointOptions;
import io.slatedb.uniffi.CloneBuilder;
import io.slatedb.uniffi.CloneSourceSpec;
import io.slatedb.uniffi.Db;
import io.slatedb.uniffi.DbBuilder;
import io.slatedb.uniffi.DbIterator;
import io.slatedb.uniffi.DbReader;
import io.slatedb.uniffi.DbReaderBuilder;
import io.slatedb.uniffi.DefaultMetricsRecorder;
import io.slatedb.uniffi.FlushOptions;
import io.slatedb.uniffi.FlushType;
import io.slatedb.uniffi.KeyRange;
import io.slatedb.uniffi.KeyValue;
import io.slatedb.uniffi.ObjectStore;
import io.slatedb.uniffi.ReaderMode;
import io.slatedb.uniffi.Settings;
import io.slatedb.uniffi.WriteBatch;
import io.slatedb.uniffi.WriteOptions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

/**
 * Owns one subtask's SlateDB database: opens it, restores it, checkpoints it, closes it. A restore
 * clones from a checkpoint's pinned manifest instead of copying data, clipped to this subtask's key
 * groups, and a scale-down that hands over several source handles clones the one with the largest
 * overlap and copies the rest. Full rescale design, including why a restart takes a fresh generation
 * directory instead of reopening in place: README §6.4.
 */
class SlateDbResource implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(SlateDbResource.class);

    private static final Executor CALLBACKS = SlateDbCallbackPool.executor();

    private static final Duration ADMIN_TIMEOUT = Duration.ofMinutes(5);

    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(30);

    /**
     * Durability off for the restore copy: each batch is flushed explicitly afterward, so a durable
     * write here would just be a second wait on the same flush.
     */
    private static final WriteOptions NON_DURABLE = new WriteOptions(0L);

    /** How many entries one restore-copy batch holds before it is committed. */
    private static final int COPY_BATCH_ENTRIES = 1_000;

    /**
     * How many bytes one restore-copy batch holds before it is committed. A count on its own is not
     * enough, because a thousand large values would be a batch of any size at all.
     */
    private static final long COPY_BATCH_BYTES = 4L << 20;

    /**
     * Prefix every checkpoint this backend pins carries, followed by the Flink checkpoint id. {@code
     * listCheckpoints} also returns the unnamed pin a clone leaves at its parent to hold the SSTs a live
     * clone still reads; matching on this prefix keeps {@link #sweepBelow} from ever deleting that one.
     */
    static final String CHECKPOINT_NAME_PREFIX = "flink-cp-";

    /**
     * Prefix a savepoint pins under instead of {@link #CHECKPOINT_NAME_PREFIX}, so {@link
     * #refreshCheckpoints} and {@link #sweepBelow} never touch it: a savepoint is unbounded and lives
     * until something disposes it, not subject to {@code checkpoint.lifetime} or {@code
     * state.checkpoints.num-retained} (DESIGN-GAP-PLAN.md Phase 2).
     */
    static final String SAVEPOINT_NAME_PREFIX = "flink-sp-";

    /**
     * Directory for one generation of this subtask's database, under {@link #basePath}: {@code
     * <base>/g<n>}. See the class javadoc and README §6.4 for why a restart takes the next free
     * generation instead of reopening its old one.
     */
    private static final String GENERATION_PREFIX = "/g";

    /**
     * How many generations to try before giving up. This many all occupied means something is wrong
     * with the store, not the job.
     */
    private static final int MAX_GENERATION_PROBE = 1024;

    private final String objectStoreUri;

    /** Where this subtask's databases live: one generation directory per restore. */
    private final String basePath;

    /** Generation directory this database occupies; null until {@link #open} picks one. */
    private String dbPath;

    private final KeyGroupRange keyGroupRange;
    private final int numberOfKeyGroups;
    private final SlateDbKeyEncoder keyEncoder;
    private final String compressionCodec;
    private final long checkpointLifetimeMs;

    /** Extra SlateDB settings from {@code state.backend.slatedb.settings.*}, in key order. */
    private final Map<String, String> extraSettings;

    /** How much of the lifetime may pass before {@link #refreshCheckpoints} pushes the expiry forward. */
    private final double refreshFraction;

    private final boolean sweepOrphans;

    /**
     * {@code state.checkpoints.num-retained}: how many newest {@code flink-cp-*} pins {@link
     * #sweepBelow} keeps at a restore source, since Flink may still restore a different subtask, or a
     * later job, from an older one.
     */
    private final int numRetainedCheckpoints;

    /** The recorder the database reports into. SlateDB installs a no-op one otherwise (§18). */
    private final DefaultMetricsRecorder metricsRecorder = new DefaultMetricsRecorder();

    /** State-name-to-id map the restored data is encoded against; empty when there was nothing to restore from. */
    private final Map<String, Integer> restoredStateIds = new HashMap<>();

    /**
     * Timer elements a canonical import decoded but did not write anywhere, keyed by state name: a
     * PRIORITY_QUEUE entry has no SlateDB row of its own (Phase 2 fact 3), so it waits here for
     * {@link SlateDbKeyedStateBackend#create} to bulk-add into that state's fresh heap queue. Empty
     * outside a canonical restore.
     */
    private final Map<String, List<Object>> timerStash = new HashMap<>();

    private ObjectStore store;
    private Db db;
    private Admin admin;

    /** When the pinned checkpoints last had their expiry pushed forward. Zero until the first refresh. */
    private long lastRefreshMs;

    SlateDbResource(
            String objectStoreUri,
            String basePath,
            KeyGroupRange keyGroupRange,
            int numberOfKeyGroups,
            SlateDbKeyEncoder keyEncoder,
            String compressionCodec,
            long checkpointLifetimeMs,
            Map<String, String> extraSettings,
            double refreshFraction,
            boolean sweepOrphans,
            int numRetainedCheckpoints) {
        this.objectStoreUri = objectStoreUri;
        this.basePath = basePath;
        this.keyGroupRange = keyGroupRange;
        this.numberOfKeyGroups = numberOfKeyGroups;
        this.keyEncoder = keyEncoder;
        this.compressionCodec = compressionCodec;
        this.checkpointLifetimeMs = checkpointLifetimeMs;
        this.numRetainedCheckpoints = numRetainedCheckpoints;
        this.extraSettings = extraSettings;
        this.refreshFraction = refreshFraction;
        this.sweepOrphans = sweepOrphans;
    }

    private static <T> T await(CompletableFuture<T> future) throws Exception {
        return SlateDbFutures.await(future, ADMIN_TIMEOUT);
    }

    Db getDb() {
        return db;
    }

    /** The generation directory in use, or the base path before {@link #open} has picked one. */
    String getDbPath() {
        return dbPath == null ? basePath : dbPath;
    }

    DefaultMetricsRecorder getMetricsRecorder() {
        return metricsRecorder;
    }

    /**
     * State ids the restored data is encoded against; empty for a fresh database or a restore from a
     * version-1 handle, which didn't record them.
     */
    Map<String, Integer> getRestoredStateIds() {
        return restoredStateIds;
    }

    /**
     * Timer elements staged by a canonical import; see {@link #timerStash}. Empty outside a canonical
     * restore.
     */
    Map<String, List<Object>> getTimerStash() {
        return timerStash;
    }

    /**
     * Opens the database, cloning from a checkpoint first when this is a restore, or importing a
     * RocksDB/ForSt canonical savepoint directly when every handle is one ({@link
     * SlateDbCanonicalImporter}).
     *
     * @param restoreHandles handles Flink assigned to this subtask, possibly empty and possibly several
     * @param keySerializer the running job's key serializer, needed only to validate a canonical
     *     savepoint's own key schema against it (MIGRATION-PLAN.md Phase 2)
     * @param userCodeClassLoader needed only to deserialize a canonical savepoint's serializer
     *     snapshots, which may reference user-code classes
     */
    <K> void open(
            Collection<KeyedStateHandle> restoreHandles,
            TypeSerializer<K> keySerializer,
            ClassLoader userCodeClassLoader)
            throws Exception {
        store = ObjectStore.resolve(objectStoreUri);

        if (SlateDbCanonicalImporter.isCanonicalRestore(restoreHandles)) {
            openCanonical(restoreHandles, keySerializer, userCodeClassLoader);
            return;
        }

        List<SlateDbCheckpointPointer> sources = new ArrayList<>(restoreHandles.size());
        for (KeyedStateHandle handle : restoreHandles) {
            Optional<SlateDbCheckpointPointer> pointer =
                    SlateDbCheckpointPointer.fromKeyedStateHandle(handle);
            if (pointer.isEmpty()) {
                throw new FlinkRuntimeException(
                        "Cannot restore SlateDB state from handle of type "
                                + handle.getClass().getName()
                                + ". A SlateDB job can only restore from a SlateDB checkpoint.");
            }
            sources.add(pointer.get());
        }

        SlateDbCheckpointPointer base = sources.isEmpty() ? null : pickBase(sources);
        dbPath = freeGeneration();
        if (base != null) {
            restoredStateIds.putAll(base.stateIds());
            cloneFrom(base);
        }

        DbBuilder builder = new DbBuilder(dbPath, store);
        try (Settings settings = SlateDbSettingsBuilder.build(compressionCodec, extraSettings)) {
            builder.withSettings(settings);
        }
        // Required, or SlateDB keeps its no-op recorder and reports nothing (§18); it outlives the
        // builder, and SlateDbMetrics reads it on each scrape.
        builder.withMetricsRecorder(metricsRecorder);
        db = await(builder.build(CALLBACKS));

        admin = new AdminBuilder(dbPath, store).build();

        long copied = sources.size() > 1 ? copyNonBaseSources(sources, base) : 0L;

        LOG.info(
                "Opened SlateDB state at {} (store {}, key groups {}, compression {}){}",
                dbPath,
                objectStoreUri,
                keyGroupRange,
                compressionCodec,
                base == null
                        ? ""
                        : " restored from "
                                + base
                                + (copied == 0
                                        ? ""
                                        : " plus "
                                                + copied
                                                + " entries copied from "
                                                + (sources.size() - 1)
                                                + " more handles"));

        if (sweepOrphans) {
            sweepOrphanedCheckpoints(sources);
        }
    }

    /**
     * Canonical savepoint path: there is no SlateDB checkpoint to clone from, so the fresh generation
     * opens empty and {@link SlateDbCanonicalImporter} fills it directly from the RocksDB/ForSt-shaped
     * handles. Nothing to sweep afterward either, since a canonical savepoint pins nothing of ours.
     *
     * <p>A failed import leaves a half-written manifest at {@code dbPath} that nothing explicitly
     * deletes, the same as any other failed open: {@link #freeGeneration} treats any occupied
     * generation as unusable regardless of why, so a retry moves on to the next one rather than
     * risking reopening a half-imported database. Explicit directory deletion is the same gap
     * {@link #freeGeneration}'s own javadoc already names (§15.7 phase 9), not a new one.
     */
    private <K> void openCanonical(
            Collection<KeyedStateHandle> restoreHandles,
            TypeSerializer<K> keySerializer,
            ClassLoader userCodeClassLoader)
            throws Exception {
        dbPath = freeGeneration();

        DbBuilder builder = new DbBuilder(dbPath, store);
        try (Settings settings = SlateDbSettingsBuilder.build(compressionCodec, extraSettings)) {
            builder.withSettings(settings);
        }
        builder.withMetricsRecorder(metricsRecorder);
        db = await(builder.build(CALLBACKS));

        admin = new AdminBuilder(dbPath, store).build();

        SlateDbCanonicalImporter.Result imported =
                SlateDbCanonicalImporter.importInto(
                        db, keyGroupRange, keyEncoder, keySerializer, userCodeClassLoader, restoreHandles);
        restoredStateIds.putAll(imported.stateIds());
        timerStash.putAll(imported.timerStash());

        LOG.info(
                "Opened SlateDB state at {} (store {}, key groups {}, compression {}) imported from a "
                        + "canonical savepoint ({} restore handle(s), {} state(s))",
                dbPath,
                objectStoreUri,
                keyGroupRange,
                compressionCodec,
                restoreHandles.size(),
                imported.stateIds().size());
    }

    /**
     * The first generation directory under {@link #basePath} with no database in it, walking up from
     * {@code g0}.
     *
     * <p>{@code readManifest(null)} is the existence check: it returns null on an empty path in about a
     * millisecond locally. {@code listCheckpoints} throws instead on an empty path, and cost 300 ms
     * finding that out on the first call.
     *
     * <p>{@link #sweepOrphanedCheckpoints} unpins what old generations hold so compaction can drop their
     * SSTs; deleting the directories themselves needs a store listing the uniffi binding doesn't expose
     * (§15.7 phase 9).
     */
    private String freeGeneration() throws Exception {
        for (int generation = 0; generation < MAX_GENERATION_PROBE; generation++) {
            String candidate = basePath + GENERATION_PREFIX + generation;
            if (!databaseExistsAt(candidate)) {
                if (generation > 0) {
                    LOG.info(
                            "Opening SlateDB generation {} at {}: {} earlier generation(s) hold databases "
                                    + "from attempts that have ended",
                            generation,
                            candidate,
                            generation);
                }
                return candidate;
            }
        }
        throw new FlinkRuntimeException(
                "Found "
                        + MAX_GENERATION_PROBE
                        + " SlateDB generations under "
                        + basePath
                        + " and every one holds a database. A subtask takes one generation per restart, so "
                        + "either this job has restarted that many times or the path is being shared.");
    }

    /** Whether a path holds a database. Null manifest means nothing has ever been written there. */
    private boolean databaseExistsAt(String path) throws Exception {
        try (Admin probe = new AdminBuilder(path, store).build()) {
            return await(probe.readManifest(null, CALLBACKS)) != null;
        } catch (Exception e) {
            // Not answering isn't the same as empty; treating it that way could clone over the old database.
            throw new FlinkRuntimeException(
                    "Could not tell whether a SlateDB database exists at " + path, e);
        }
    }

    /**
     * Unpins checkpoints nothing points at anymore, at the paths this subtask restored from: pins {@link
     * #checkpoint} left when a TaskManager died before Flink confirmed a later one, and every pin an
     * abandoned generation's attempt created. A pinned checkpoint holds its SSTs against compaction, so
     * this is disk that stays paid for until something unpins it.
     *
     * <p>Only {@code flink-cp-*} names are candidates: never the unnamed pin a clone leaves at its
     * parent, and never a {@link #SAVEPOINT_NAME_PREFIX} pin. Keeps the newest {@link
     * #numRetainedCheckpoints} at or below the checkpoint being restored from and deletes the rest, since
     * {@code state.checkpoints.num-retained} above 1 means an older retained checkpoint must stay
     * separately restorable (DESIGN-GAP-PLAN.md Phase 2).
     *
     * <p>Best-effort: a pin that won't list or delete just stays as disk nobody freed; logged, not fatal.
     */
    private void sweepOrphanedCheckpoints(List<SlateDbCheckpointPointer> sources) {
        // Empty when this subtask restored from nothing; there's no source path and nothing to sweep.
        for (SlateDbCheckpointPointer source : sources) {
            sweepBelow(source.dbPath(), source.checkpointId());
        }
    }

    /**
     * Deletes {@code flink-cp-*} pins below Flink checkpoint {@code below} at one path, keeping the
     * newest {@link #numRetainedCheckpoints}. See {@link #sweepOrphanedCheckpoints} for what counts as
     * a candidate.
     */
    private void sweepBelow(String path, long below) {
        List<Checkpoint> pinned;
        try (Admin sourceAdmin = new AdminBuilder(path, store).build()) {
            pinned = await(sourceAdmin.listCheckpoints(null, CALLBACKS));

            List<Checkpoint> candidates = new ArrayList<>();
            for (Checkpoint checkpoint : pinned) {
                OptionalLong flinkId = flinkCheckpointIdOf(checkpoint);
                if (flinkId.isPresent() && flinkId.getAsLong() < below) {
                    candidates.add(checkpoint);
                }
            }
            // Newest first. The restored-from checkpoint is always >= below and outside this list, but it
            // counts as the newest retained one, so candidates only need to supply numRetainedCheckpoints - 1 more.
            candidates.sort(
                    (a, b) ->
                            Long.compare(
                                    flinkCheckpointIdOf(b).orElse(-1L),
                                    flinkCheckpointIdOf(a).orElse(-1L)));
            int toKeep = Math.max(0, numRetainedCheckpoints - 1);

            int deleted = 0;
            for (int i = toKeep; i < candidates.size(); i++) {
                Checkpoint checkpoint = candidates.get(i);
                try {
                    await(sourceAdmin.deleteCheckpoint(checkpoint.id(), CALLBACKS));
                    deleted++;
                } catch (Exception e) {
                    LOG.warn(
                            "Could not delete orphaned SlateDB checkpoint {} ({}) at {}",
                            checkpoint.id(),
                            checkpoint.name(),
                            path,
                            e);
                }
            }

            if (deleted > 0) {
                LOG.info(
                        "Swept {} orphaned SlateDB checkpoint(s) at {} below Flink checkpoint {}, "
                                + "keeping the newest {} of {} pinned",
                        deleted,
                        path,
                        below,
                        Math.min(toKeep, candidates.size()),
                        pinned.size());
            } else {
                LOG.debug(
                        "No orphaned SlateDB checkpoints at {} below Flink checkpoint {} ({} pinned)",
                        path,
                        below,
                        pinned.size());
            }
        } catch (Exception e) {
            LOG.warn("Could not list SlateDB checkpoints at {} to sweep orphans", path, e);
        }
    }

    /**
     * The Flink checkpoint id inside a pinned checkpoint's name, or empty if this backend didn't write
     * that name (an unnamed clone-parent pin) or the suffix doesn't parse. Either way, leave it alone.
     */
    private static OptionalLong flinkCheckpointIdOf(Checkpoint checkpoint) {
        String name = checkpoint.name();
        if (name == null || !name.startsWith(CHECKPOINT_NAME_PREFIX)) {
            return OptionalLong.empty();
        }
        try {
            return OptionalLong.of(
                    Long.parseLong(name.substring(CHECKPOINT_NAME_PREFIX.length())));
        } catch (NumberFormatException e) {
            return OptionalLong.empty();
        }
    }

    /**
     * Picks the clone source: the one whose key groups overlap this subtask's range the most. A clone
     * costs nothing per key and a scan-copy costs a read and a write per key, so the largest overlap
     * leaves the least left to copy.
     */
    private SlateDbCheckpointPointer pickBase(List<SlateDbCheckpointPointer> sources) {
        SlateDbCheckpointPointer best = null;
        int bestOverlap = -1;
        for (SlateDbCheckpointPointer candidate : sources) {
            int overlap = overlapWithOwnRange(candidate.keyGroupRange());
            if (overlap > bestOverlap) {
                best = candidate;
                bestOverlap = overlap;
            }
        }
        return best;
    }

    private int overlapWithOwnRange(KeyGroupRange other) {
        return keyGroupRange.getIntersection(other).getNumberOfKeyGroups();
    }

    /**
     * Copies the rest of a scale-down: each non-base source is read at its own checkpoint over the key
     * range it shares with this subtask, and written into the freshly cloned database. Key groups never
     * overlap between old subtasks, so no key arrives twice. State ids get rewritten from each source's
     * map to this database's, since the same name can hold a different id per source.
     *
     * @return how many entries were copied
     */
    private long copyNonBaseSources(
            List<SlateDbCheckpointPointer> sources, SlateDbCheckpointPointer base) throws Exception {
        long copied = 0;

        // Own store, closed with the copy; see cloneFrom for why it can't share this resource's store.
        try (ObjectStore readStore = ObjectStore.resolve(objectStoreUri)) {
            for (SlateDbCheckpointPointer source : sources) {
                if (source == base) {
                    continue;
                }
                KeyGroupRange slice = keyGroupRange.getIntersection(source.keyGroupRange());
                if (slice.getNumberOfKeyGroups() == 0) {
                    // Flink shouldn't hand over a handle with nothing for this subtask, but reading it
                    // anyway would scan the whole database, so log it and skip.
                    LOG.warn(
                            "Restore handle {} has no key groups in common with {}; skipping it",
                            source,
                            keyGroupRange);
                    continue;
                }
                copied += copySlice(readStore, source, slice, idTranslation(source));
            }
        }

        if (copied > 0) {
            // Flushes what was just copied into SSTs instead of leaving it in the memtable. SlateDB would
            // flush on its own eventually, but the copy's size follows how far the job scaled down.
            await(db.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE), CALLBACKS));
        }
        return copied;
    }

    /**
     * Builds the source-id to this-database-id translation for one non-base source. A name the source
     * knows and this database doesn't gets a fresh id, so state that only existed on a merged-in subtask
     * still survives; an entry with no name in the source's map keeps its id untranslated, and
     * {@link #copySlice} counts those for the log.
     */
    private Map<Integer, Integer> idTranslation(SlateDbCheckpointPointer source) {
        Map<Integer, Integer> translation = new HashMap<>();
        for (Map.Entry<String, Integer> entry : source.stateIds().entrySet()) {
            int target =
                    restoredStateIds.computeIfAbsent(entry.getKey(), name -> nextFreeStateId());
            translation.put(entry.getValue(), target);
        }
        return translation;
    }

    /** The lowest id no state holds. Ids start at 1, matching what the backend hands out. */
    private int nextFreeStateId() {
        int candidate = 1;
        while (restoredStateIds.containsValue(candidate)) {
            candidate++;
        }
        return candidate;
    }

    /** Reads one source's slice at its checkpoint and writes it here. Returns the entry count. */
    private long copySlice(
            ObjectStore readStore,
            SlateDbCheckpointPointer source,
            KeyGroupRange slice,
            Map<Integer, Integer> idTranslation)
            throws Exception {
        byte[] start = keyEncoder.rangeStart(slice);
        byte[] end = keyEncoder.rangeEndExclusive(slice, numberOfKeyGroups);
        KeyRange range = new KeyRange(start, true, end, false);

        long copied = 0;
        long untranslated = 0;
        try (DbReaderBuilder readerBuilder = new DbReaderBuilder(source.dbPath(), readStore)) {
            readerBuilder.withReaderMode(new ReaderMode.Checkpoint(source.slateCheckpointId()));
            DbReader reader = await(readerBuilder.build(CALLBACKS));
            try {
                DbIterator iterator = await(reader.scan(range, CALLBACKS));
                try {
                    WriteBatch batch = new WriteBatch();
                    int batched = 0;
                    long batchedBytes = 0;
                    try {
                        for (KeyValue kv = await(iterator.next(CALLBACKS));
                                kv != null;
                                kv = await(iterator.next(CALLBACKS))) {
                            byte[] key = kv.key();
                            Integer target = idTranslation.get(keyEncoder.extractStateId(key));
                            if (target == null) {
                                untranslated++;
                            } else {
                                keyEncoder.writeStateId(key, target);
                            }
                            batch.put(key, kv.value());
                            batched++;
                            batchedBytes += key.length + kv.value().length;
                            copied++;
                            if (batched >= COPY_BATCH_ENTRIES || batchedBytes >= COPY_BATCH_BYTES) {
                                // A batch is single-use, so committing one means starting another.
                                await(db.writeWithOptions(batch, NON_DURABLE, CALLBACKS)).close();
                                batch.close();
                                batch = new WriteBatch();
                                batched = 0;
                                batchedBytes = 0;
                            }
                        }
                        if (batched > 0) {
                            await(db.writeWithOptions(batch, NON_DURABLE, CALLBACKS)).close();
                        }
                    } finally {
                        batch.close();
                    }
                } finally {
                    iterator.close();
                }
            } finally {
                await(reader.shutdown(CALLBACKS));
                reader.close();
            }
        }

        LOG.info(
                "Copied {} entries from SlateDB checkpoint {} at {} for key groups {}{}",
                copied,
                source.slateCheckpointId(),
                source.dbPath(),
                slice,
                untranslated == 0
                        ? ""
                        : " (" + untranslated + " with a state id the handle did not name)");
        return copied;
    }

    /**
     * Clones a checkpoint into this subtask's path, clipped to the key groups it owns. Key encoding puts
     * the key group first in big-endian order, so the range is a contiguous run of bytes and SlateDB can
     * drop whole SSTs outside it by comparing bounds; a null bound is unbounded, for the top key group,
     * whose prefix has no successor.
     */
    private void cloneFrom(SlateDbCheckpointPointer source) throws Exception {
        byte[] start = keyEncoder.rangeStart(keyGroupRange);
        byte[] end = keyEncoder.rangeEndExclusive(keyGroupRange, numberOfKeyGroups);
        KeyRange projection = new KeyRange(start, true, end, false);

        CloneSourceSpec spec =
                new CloneSourceSpec(source.dbPath(), source.slateCheckpointId(), projection);

        // Admin must point at the source database, so its ObjectStore is resolved and closed on its own,
        // not shared with this resource's. uniffi handles are reference counted; sharing a store that
        // later closes leaves the survivor pointing at a torn-down native handle, which fails on shutdown.
        try (ObjectStore cloneStore = ObjectStore.resolve(objectStoreUri);
                Admin sourceAdmin = new AdminBuilder(source.dbPath(), cloneStore).build()) {
            CloneBuilder clone = sourceAdmin.createCloneBuilderFromSource(spec);
            clone.withClonePath(dbPath);
            clone.withObjectStore(cloneStore);
            clone.withProjectionRange(projection);
            await(clone.build(CALLBACKS));
        }

        LOG.info(
                "Cloned SlateDB checkpoint {} from {} into {} clipped to {}",
                source.slateCheckpointId(),
                source.dbPath(),
                dbPath,
                keyGroupRange);
    }

    /**
     * Takes a checkpoint: flushes the memtable, then pins a detached checkpoint. The flush has to come
     * first, since writes commit with {@code awaitDurable=false} and pinning before the flush would miss
     * whatever was still sitting in the memtable. Detached, not attached, because an attached checkpoint
     * dies with the database and a retained Flink checkpoint must outlive the job.
     *
     * <p>{@code isSavepoint} only changes the pin's name prefix and lifetime: unbounded and
     * {@link #SAVEPOINT_NAME_PREFIX} for a savepoint, {@code checkpoint.lifetime} and
     * {@link #CHECKPOINT_NAME_PREFIX} otherwise. Whether that pin is ever deleted is
     * {@link SlateDbKeyedStateBackend}'s decision, not this method's (DESIGN-GAP-PLAN.md Phase 2).
     *
     * <p>Synchronized against {@link #close()}: cancellation can close this resource from the Canceler
     * thread while the task thread is still inside a checkpoint, and a flush after shutdown fails with
     * "db is closed".
     */
    synchronized SlateDbCheckpointPointer checkpoint(
            long flinkCheckpointId, Map<String, Integer> stateIds, boolean isSavepoint) throws Exception {
        if (db == null) {
            throw new FlinkRuntimeException(
                    "Cannot checkpoint SlateDB state at " + dbPath + ": the database is closed");
        }
        await(db.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE), CALLBACKS));

        Long lifetime = isSavepoint || checkpointLifetimeMs <= 0 ? null : checkpointLifetimeMs;
        String name =
                (isSavepoint ? SAVEPOINT_NAME_PREFIX : CHECKPOINT_NAME_PREFIX) + flinkCheckpointId;
        CheckpointOptions options = new CheckpointOptions(lifetime, null, name);
        CheckpointCreateResult result = await(admin.createDetachedCheckpoint(options, CALLBACKS));

        LOG.debug(
                "SlateDB checkpoint {} (manifest {}) for Flink {} {}",
                result.id(),
                result.manifestId(),
                isSavepoint ? "savepoint" : "checkpoint",
                flinkCheckpointId);
        return new SlateDbCheckpointPointer(
                dbPath, result.id(), keyGroupRange, flinkCheckpointId, stateIds);
    }

    /**
     * Pushes every pinned checkpoint's expiry forward by a full lifetime; a no-op when
     * {@code checkpoint.lifetime} is unbounded (the default), since nothing to refresh ever expires.
     * Needed because a retained Flink checkpoint has no expiry of its own, and letting the matching
     * SlateDB checkpoint's lifetime lapse turns it into a pointer at nothing, discovered only when
     * something tries to restore from it.
     *
     * <p>Runs from the checkpoint path instead of a timer: the callbacks already arrive on their own
     * schedule, a daemon thread would need its own shutdown handshake against {@link #close()}, and a
     * job that stops checkpointing for longer than the lifetime is already in trouble before its
     * checkpoint expires.
     *
     * <p>Refreshes every {@code flink-cp-*} pin, not only the newest, since the older one is still what
     * a restore would use if the newer checkpoint never completes.
     */
    synchronized void refreshCheckpoints() {
        if (checkpointLifetimeMs <= 0 || admin == null) {
            return;
        }
        long now = System.currentTimeMillis();
        long interval = Math.max(1L, (long) (checkpointLifetimeMs * refreshFraction));
        if (now - lastRefreshMs < interval) {
            return;
        }
        lastRefreshMs = now;

        try {
            int refreshed = 0;
            for (Checkpoint checkpoint : await(admin.listCheckpoints(null, CALLBACKS))) {
                if (flinkCheckpointIdOf(checkpoint).isEmpty()) {
                    // An unnamed pin belongs to a clone; this backend doesn't own its lifetime.
                    continue;
                }
                await(admin.refreshCheckpoint(checkpoint.id(), checkpointLifetimeMs, CALLBACKS));
                refreshed++;
            }
            LOG.debug(
                    "Refreshed {} pinned SlateDB checkpoint(s) at {} to {} ms",
                    refreshed,
                    dbPath,
                    checkpointLifetimeMs);
        } catch (Exception e) {
            // Not fatal by itself: most of the lifetime is still left and the next checkpoint tries again.
            // Only repeated failure through the whole lifetime would matter, which is why this only warns.
            LOG.warn(
                    "Could not refresh pinned SlateDB checkpoints at {}. A retained Flink checkpoint will "
                            + "become unrestorable if this keeps failing for {} ms.",
                    dbPath,
                    checkpointLifetimeMs,
                    e);
        }
    }

    /** Drops a pinned checkpoint. Called when Flink subsumes or aborts one. */
    synchronized void deleteCheckpoint(String slateCheckpointId) {
        if (admin == null) {
            LOG.debug(
                    "Skipping delete of SlateDB checkpoint {}: {} is already closed",
                    slateCheckpointId,
                    dbPath);
            return;
        }
        try {
            await(admin.deleteCheckpoint(slateCheckpointId, CALLBACKS));
        } catch (Exception e) {
            // A checkpoint that won't delete is just wasted disk. Logged and skipped, since throwing here
            // would fail the job over a cleanup problem.
            LOG.warn("Could not delete SlateDB checkpoint {}", slateCheckpointId, e);
        }
    }

    /**
     * Shuts the database down and releases the native handles. Synchronized and idempotent: on
     * cancellation Flink closes the backend from both the task thread and the Canceler thread, and
     * whichever arrives second must not call {@code shutdown} on an already-closed database.
     */
    @Override
    public synchronized void close() {
        if (db != null) {
            try {
                SlateDbFutures.await(db.shutdown(CALLBACKS), CLOSE_TIMEOUT);
            } catch (Exception e) {
                LOG.warn("SlateDB shutdown failed for {}", dbPath, e);
            }
            db.close();
            db = null;
        }
        if (admin != null) {
            admin.close();
            admin = null;
        }
        if (store != null) {
            store.close();
            store = null;
        }
        // Closed last, so a scrape landing mid-shutdown still reads a live recorder. SlateDbMetrics
        // catches the throw either way, but a closed handle read once per interval would log forever.
        metricsRecorder.close();
    }
}
