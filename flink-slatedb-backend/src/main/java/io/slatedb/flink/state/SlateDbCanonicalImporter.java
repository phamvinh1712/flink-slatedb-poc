package io.slatedb.flink.state;

import org.apache.flink.api.common.state.StateDescriptor;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyGroupsSavepointStateHandle;
import org.apache.flink.runtime.state.KeyedStateHandle;
import org.apache.flink.runtime.state.StateSerializerProvider;
import org.apache.flink.runtime.state.metainfo.StateMetaInfoSnapshot;
import org.apache.flink.runtime.state.restore.FullSnapshotRestoreOperation;
import org.apache.flink.runtime.state.restore.KeyGroup;
import org.apache.flink.runtime.state.restore.KeyGroupEntry;
import org.apache.flink.runtime.state.restore.SavepointRestoreResult;
import org.apache.flink.runtime.state.restore.ThrowingIterator;
import org.apache.flink.util.FlinkRuntimeException;

import io.slatedb.uniffi.Db;
import io.slatedb.uniffi.FlushOptions;
import io.slatedb.uniffi.FlushType;
import io.slatedb.uniffi.WriteBatch;
import io.slatedb.uniffi.WriteOptions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executor;

/**
 * Imports a RocksDB/ForSt canonical savepoint straight into a fresh SlateDB database:
 * {@link SlateDbResource#open} hands this the restore handles instead of ever cloning them, since a
 * canonical savepoint is Flink's own portable format, not a SlateDB checkpoint pointer.
 *
 * <p>Two passes over the handles, mirroring Cobble's {@code CanonicalSavepointRestoreOperation}:
 * {@link #preflight} reads every handle's state metadata only, checking that a name seen in several
 * handles (a scale-in restore combining subtasks) agrees on kind and serializer schema, then closes
 * each handle's row iterator unconsumed. {@link #importRows} then re-opens fresh streams and writes
 * rows for real. Two passes, and two separate throw-away {@link StateSerializerProvider}s, because
 * {@code setPreviousSerializerSnapshotForRestoredState} is one-shot per provider instance and this
 * importer has no long-lived provider of its own to reuse the way a backend builder would.
 *
 * <p>Keys transcode as an opaque byte splice, never a decode: a canonical KEY_VALUE entry's key is
 * exactly what RocksDB/ForSt's own composite-key writer produced,
 * {@code [keyGroup][key][namespace][userKey?]}, the same layout {@link SlateDbKeyEncoder} already
 * uses minus its 2 state-id bytes, so importing one is {@link SlateDbKeyEncoder#spliceStateId}.
 * Values never transcode at all: list, map, value, reducing and aggregating state's on-disk value
 * bytes are already identical between the two backends (MIGRATION-PLAN.md Phase 1). A PRIORITY_QUEUE
 * entry (a timer) is the one case that actually deserializes: its key alone, past the key-group
 * prefix, decodes via the state's own registered element serializer into a live timer object, staged
 * in {@link Result#timerStash} for {@link SlateDbKeyedStateBackend#create} to bulk-add once the heap
 * queue for that state exists.
 */
final class SlateDbCanonicalImporter {

    private static final Logger LOG = LoggerFactory.getLogger(SlateDbCanonicalImporter.class);

    private static final Executor CALLBACKS = SlateDbCallbackPool.executor();

    private static final Duration ADMIN_TIMEOUT = Duration.ofMinutes(5);

    /**
     * Durability off: {@link #importRows} flushes explicitly once after the last batch, so a durable
     * write here would just be a second wait on the same flush. Matches {@link SlateDbResource}'s own
     * restore-copy path.
     */
    private static final WriteOptions NON_DURABLE = new WriteOptions(0L);

    private static final int BATCH_ENTRIES = 4_000;
    private static final long BATCH_BYTES = 4L << 20;

    private static final Set<StateDescriptor.Type> SUPPORTED_KEYED_STATE_TYPES =
            EnumSet.of(
                    StateDescriptor.Type.VALUE,
                    StateDescriptor.Type.LIST,
                    StateDescriptor.Type.MAP,
                    StateDescriptor.Type.REDUCING,
                    StateDescriptor.Type.AGGREGATING);

    private SlateDbCanonicalImporter() {}

    /** What one import produced: the minted name-to-id map and the timers staged for {@code create()}. */
    record Result(Map<String, Integer> stateIds, Map<String, List<Object>> timerStash) {}

    /**
     * Whether {@code handles} are canonical savepoint handles this importer should run on: true if
     * every one is, false if none are. A mix throws, naming the distinct classes, since Flink never
     * hands a restore a blend of formats and a job whose handles disagree needs a human to pick one
     * source, not a silent partial import.
     */
    static boolean isCanonicalRestore(Collection<KeyedStateHandle> handles) {
        Set<String> canonicalClasses = new LinkedHashSet<>();
        Set<String> nonCanonicalClasses = new LinkedHashSet<>();
        for (KeyedStateHandle handle : handles) {
            if (handle instanceof KeyGroupsSavepointStateHandle) {
                canonicalClasses.add(handle.getClass().getName());
            } else {
                nonCanonicalClasses.add(handle.getClass().getName());
            }
        }
        if (!canonicalClasses.isEmpty() && !nonCanonicalClasses.isEmpty()) {
            throw new FlinkRuntimeException(
                    "Cannot restore SlateDB state from a mix of canonical savepoint handles "
                            + canonicalClasses
                            + " and non-canonical handles "
                            + nonCanonicalClasses
                            + ". Restart the job from a single source: either a canonical savepoint or "
                            + "a SlateDB checkpoint.");
        }
        return !canonicalClasses.isEmpty();
    }

    /** Imports every handle into {@code db}, already open and empty. Returns the ids and timer stash. */
    static <K> Result importInto(
            Db db,
            KeyGroupRange keyGroupRange,
            SlateDbKeyEncoder keyEncoder,
            TypeSerializer<K> keySerializer,
            ClassLoader userCodeClassLoader,
            Collection<KeyedStateHandle> handles)
            throws Exception {
        LinkedHashMap<String, TrackedState> tracked =
                preflight(keyGroupRange, keySerializer, userCodeClassLoader, handles);

        Map<String, Integer> stateIds = new LinkedHashMap<>();
        int nextId = 1;
        for (Map.Entry<String, TrackedState> entry : tracked.entrySet()) {
            if (entry.getValue().backendType == StateMetaInfoSnapshot.BackendStateType.KEY_VALUE) {
                stateIds.put(entry.getKey(), nextId++);
            }
        }

        Map<String, List<Object>> timerStash = new HashMap<>();
        long imported =
                importRows(
                        db,
                        keyGroupRange,
                        keyEncoder,
                        keySerializer,
                        userCodeClassLoader,
                        handles,
                        stateIds,
                        timerStash);

        LOG.info(
                "Imported {} canonical savepoint entries across {} state(s) ({} timer queue(s) staged "
                        + "for their first create())",
                imported,
                stateIds.size(),
                timerStash.size());
        return new Result(stateIds, timerStash);
    }

    /**
     * Reads every handle's state metadata only, validating cross-handle consistency, then closes each
     * handle's row iterator unconsumed. A throw-away key-serializer provider, since this pass exists
     * only to validate and discard, never to become the serializer a running backend keeps using.
     */
    private static <K> LinkedHashMap<String, TrackedState> preflight(
            KeyGroupRange keyGroupRange,
            TypeSerializer<K> keySerializer,
            ClassLoader userCodeClassLoader,
            Collection<KeyedStateHandle> handles)
            throws Exception {
        LinkedHashMap<String, TrackedState> tracked = new LinkedHashMap<>();
        FullSnapshotRestoreOperation<K> op =
                new FullSnapshotRestoreOperation<>(
                        keyGroupRange,
                        userCodeClassLoader,
                        handles,
                        StateSerializerProvider.fromNewRegisteredSerializer(keySerializer));
        try (ThrowingIterator<SavepointRestoreResult> results = op.restore()) {
            while (results.hasNext()) {
                SavepointRestoreResult result = results.next();
                ThrowingIterator<KeyGroup> keyGroups = result.getRestoredKeyGroups();
                try {
                    for (StateMetaInfoSnapshot snapshot : result.getStateMetaInfoSnapshots()) {
                        trackMetadata(tracked, snapshot);
                    }
                } finally {
                    keyGroups.close();
                }
            }
        }
        return tracked;
    }

    /**
     * Re-opens fresh streams for the same handles and writes every KEY_VALUE entry into {@code db},
     * splicing in its minted state id; every PRIORITY_QUEUE entry decodes into a live element instead
     * and joins {@code timerStash}. A fresh throw-away key-serializer provider again, distinct from
     * {@link #preflight}'s: {@code setPreviousSerializerSnapshotForRestoredState} is one-shot per
     * provider instance.
     */
    private static <K> long importRows(
            Db db,
            KeyGroupRange keyGroupRange,
            SlateDbKeyEncoder keyEncoder,
            TypeSerializer<K> keySerializer,
            ClassLoader userCodeClassLoader,
            Collection<KeyedStateHandle> handles,
            Map<String, Integer> stateIds,
            Map<String, List<Object>> timerStash)
            throws Exception {
        int keyGroupPrefixBytes = keyEncoder.getKeyGroupPrefixBytes();
        DataInputDeserializer elementIn = new DataInputDeserializer();

        long imported = 0;
        WriteBatch batch = new WriteBatch();
        int batched = 0;
        long batchedBytes = 0;
        try {
            FullSnapshotRestoreOperation<K> op =
                    new FullSnapshotRestoreOperation<>(
                            keyGroupRange,
                            userCodeClassLoader,
                            handles,
                            StateSerializerProvider.fromNewRegisteredSerializer(keySerializer));
            try (ThrowingIterator<SavepointRestoreResult> results = op.restore()) {
                while (results.hasNext()) {
                    SavepointRestoreResult result = results.next();
                    Map<Integer, ResolvedState> byLocalId =
                            resolveLocalIds(result.getStateMetaInfoSnapshots(), stateIds);

                    try (ThrowingIterator<KeyGroup> keyGroups = result.getRestoredKeyGroups()) {
                        while (keyGroups.hasNext()) {
                            KeyGroup group = keyGroups.next();
                            int keyGroupId = group.getKeyGroupId();

                            try (ThrowingIterator<KeyGroupEntry> entries = group.getKeyGroupEntries()) {
                                while (entries.hasNext()) {
                                    KeyGroupEntry entry = entries.next();
                                    ResolvedState state = byLocalId.get(entry.getKvStateId());
                                    if (state == null) {
                                        throw new IOException(
                                                "Malformed canonical savepoint entry: key group "
                                                        + keyGroupId
                                                        + " references state id "
                                                        + entry.getKvStateId()
                                                        + ", which this handle's own metadata never "
                                                        + "declared.");
                                    }

                                    byte[] key = entry.getKey();
                                    int actualKeyGroup = keyEncoder.extractKeyGroup(key);
                                    if (actualKeyGroup != keyGroupId) {
                                        throw new IOException(
                                                "Malformed canonical savepoint entry for state \""
                                                        + state.name
                                                        + "\": the key's own key-group prefix ("
                                                        + actualKeyGroup
                                                        + ") does not match the key group it was read "
                                                        + "from ("
                                                        + keyGroupId
                                                        + ").");
                                    }

                                    if (state.priorityQueue) {
                                        elementIn.setBuffer(
                                                key, keyGroupPrefixBytes, key.length - keyGroupPrefixBytes);
                                        Object element = state.elementSerializer.deserialize(elementIn);
                                        timerStash
                                                .computeIfAbsent(state.name, unused -> new ArrayList<>())
                                                .add(element);
                                    } else {
                                        byte[] slateKey = keyEncoder.spliceStateId(key, state.stateId);
                                        byte[] value = entry.getValue();
                                        batch.put(slateKey, value);
                                        batched++;
                                        batchedBytes += slateKey.length + value.length;
                                        imported++;
                                        if (batched >= BATCH_ENTRIES || batchedBytes >= BATCH_BYTES) {
                                            SlateDbFutures.await(
                                                    db.writeWithOptions(batch, NON_DURABLE, CALLBACKS), ADMIN_TIMEOUT)
                                                    .close();
                                            batch.close();
                                            batch = new WriteBatch();
                                            batched = 0;
                                            batchedBytes = 0;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
            if (batched > 0) {
                SlateDbFutures.await(
                        db.writeWithOptions(batch, NON_DURABLE, CALLBACKS), ADMIN_TIMEOUT)
                        .close();
            }
        } finally {
            batch.close();
        }

        if (imported > 0) {
            SlateDbFutures.await(
                    db.flushWithOptions(new FlushOptions(FlushType.MEM_TABLE), CALLBACKS), ADMIN_TIMEOUT);
        }
        return imported;
    }

    /**
     * The local, per-handle {@code kvStateId} to name/kind/id, built once per {@link
     * SavepointRestoreResult} since {@code kvStateId} is only an index into that one handle's own
     * meta-info list (MIGRATION-PLAN.md Phase 2 fact 6), never a stable id across handles.
     */
    private static Map<Integer, ResolvedState> resolveLocalIds(
            List<StateMetaInfoSnapshot> snapshots, Map<String, Integer> stateIds) throws IOException {
        Map<Integer, ResolvedState> byLocalId = new HashMap<>();
        for (int localId = 0; localId < snapshots.size(); localId++) {
            StateMetaInfoSnapshot snapshot = snapshots.get(localId);
            String name = snapshot.getName();
            if (snapshot.getBackendStateType() == StateMetaInfoSnapshot.BackendStateType.PRIORITY_QUEUE) {
                TypeSerializer<?> elementSerializer =
                        requireSnapshot(
                                        snapshot,
                                        StateMetaInfoSnapshot.CommonSerializerKeys.VALUE_SERIALIZER,
                                        "timer element")
                                .restoreSerializer();
                byLocalId.put(localId, ResolvedState.priorityQueue(name, elementSerializer));
            } else {
                byLocalId.put(localId, ResolvedState.keyValue(name, stateIds.get(name)));
            }
        }
        return byLocalId;
    }

    /**
     * Folds one state's metadata into {@code tracked}: first sighting records it, a later sighting (a
     * scale-in restore's second or third handle) must agree on backend type and, for KEY_VALUE, on
     * state kind and on namespace/value serializer schema.
     */
    private static void trackMetadata(
            LinkedHashMap<String, TrackedState> tracked, StateMetaInfoSnapshot snapshot)
            throws IOException {
        String name = snapshot.getName();
        StateMetaInfoSnapshot.BackendStateType backendType = snapshot.getBackendStateType();

        if (backendType != StateMetaInfoSnapshot.BackendStateType.KEY_VALUE
                && backendType != StateMetaInfoSnapshot.BackendStateType.PRIORITY_QUEUE) {
            throw new IOException(
                    "Cannot import canonical savepoint state \""
                            + name
                            + "\": backend state type "
                            + backendType
                            + " is not something the SlateDB backend can hold. Only keyed "
                            + "value/list/map/reducing/aggregating state and timers are supported.");
        }

        if (backendType == StateMetaInfoSnapshot.BackendStateType.KEY_VALUE) {
            StateDescriptor.Type keyedType = keyedStateTypeOf(snapshot);
            if (!SUPPORTED_KEYED_STATE_TYPES.contains(keyedType)) {
                throw new IOException(
                        "Cannot import canonical savepoint state \""
                                + name
                                + "\": state kind "
                                + keyedType
                                + " is not supported by the SlateDB backend.");
            }
        }

        TrackedState existing = tracked.get(name);
        if (existing == null) {
            tracked.put(name, new TrackedState(backendType, snapshot));
            return;
        }

        if (existing.backendType != backendType) {
            throw new IOException(
                    "Cannot import canonical savepoint: state \""
                            + name
                            + "\" is "
                            + existing.backendType
                            + " in one restore handle and "
                            + backendType
                            + " in another.");
        }

        if (backendType == StateMetaInfoSnapshot.BackendStateType.KEY_VALUE) {
            checkKeyValueCompatible(name, existing.firstSnapshot, snapshot);
        } else {
            checkCompatibleAsIs(
                    name,
                    "timer element",
                    requireSnapshot(
                            existing.firstSnapshot,
                            StateMetaInfoSnapshot.CommonSerializerKeys.VALUE_SERIALIZER,
                            "timer element"),
                    requireSnapshot(
                            snapshot,
                            StateMetaInfoSnapshot.CommonSerializerKeys.VALUE_SERIALIZER,
                            "timer element"));
        }
    }

    private static void checkKeyValueCompatible(
            String name, StateMetaInfoSnapshot first, StateMetaInfoSnapshot other) throws IOException {
        StateDescriptor.Type firstType = keyedStateTypeOf(first);
        StateDescriptor.Type otherType = keyedStateTypeOf(other);
        if (firstType != otherType) {
            throw new IOException(
                    "Cannot import canonical savepoint: state \""
                            + name
                            + "\" is "
                            + firstType
                            + " in one restore handle and "
                            + otherType
                            + " in another.");
        }
        checkCompatibleAsIs(
                name,
                "namespace",
                requireSnapshot(
                        first, StateMetaInfoSnapshot.CommonSerializerKeys.NAMESPACE_SERIALIZER, "namespace"),
                requireSnapshot(
                        other,
                        StateMetaInfoSnapshot.CommonSerializerKeys.NAMESPACE_SERIALIZER,
                        "namespace"));
        checkCompatibleAsIs(
                name,
                "value",
                requireSnapshot(first, StateMetaInfoSnapshot.CommonSerializerKeys.VALUE_SERIALIZER, "value"),
                requireSnapshot(
                        other, StateMetaInfoSnapshot.CommonSerializerKeys.VALUE_SERIALIZER, "value"));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static void checkCompatibleAsIs(
            String name, String role, TypeSerializerSnapshot<?> first, TypeSerializerSnapshot<?> other)
            throws IOException {
        boolean compatible =
                ((TypeSerializerSnapshot) other).resolveSchemaCompatibility(first).isCompatibleAsIs();
        if (!compatible) {
            throw new IOException(
                    "Cannot import canonical savepoint: state \""
                            + name
                            + "\"'s "
                            + role
                            + " serializer differs across restore handles in a way that is not "
                            + "compatible as is. Restart from a single source instead of merging "
                            + "these.");
        }
    }

    private static StateDescriptor.Type keyedStateTypeOf(StateMetaInfoSnapshot snapshot) {
        return StateDescriptor.Type.valueOf(
                snapshot.getOption(StateMetaInfoSnapshot.CommonOptionsKeys.KEYED_STATE_TYPE));
    }

    private static TypeSerializerSnapshot<?> requireSnapshot(
            StateMetaInfoSnapshot snapshot,
            StateMetaInfoSnapshot.CommonSerializerKeys key,
            String role) {
        TypeSerializerSnapshot<?> found = snapshot.getTypeSerializerSnapshot(key);
        if (found == null) {
            throw new FlinkRuntimeException(
                    "Canonical savepoint state \""
                            + snapshot.getName()
                            + "\" has no "
                            + role
                            + " serializer snapshot; malformed metadata.");
        }
        return found;
    }

    /** One state name's kind, tracked from the first handle it appeared in, for later handles to check. */
    private static final class TrackedState {
        final StateMetaInfoSnapshot.BackendStateType backendType;
        final StateMetaInfoSnapshot firstSnapshot;

        TrackedState(StateMetaInfoSnapshot.BackendStateType backendType, StateMetaInfoSnapshot firstSnapshot) {
            this.backendType = backendType;
            this.firstSnapshot = firstSnapshot;
        }
    }

    /** One handle's local {@code kvStateId} resolved to a name and what to do with its entries. */
    private static final class ResolvedState {
        final String name;
        final boolean priorityQueue;
        final int stateId;
        final TypeSerializer<?> elementSerializer;

        private ResolvedState(
                String name, boolean priorityQueue, int stateId, TypeSerializer<?> elementSerializer) {
            this.name = name;
            this.priorityQueue = priorityQueue;
            this.stateId = stateId;
            this.elementSerializer = elementSerializer;
        }

        static ResolvedState keyValue(String name, int stateId) {
            return new ResolvedState(name, false, stateId, null);
        }

        static ResolvedState priorityQueue(String name, TypeSerializer<?> elementSerializer) {
            return new ResolvedState(name, true, -1, elementSerializer);
        }
    }
}
