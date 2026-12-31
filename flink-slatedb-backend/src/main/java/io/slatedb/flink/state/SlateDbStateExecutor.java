package io.slatedb.flink.state;

import org.apache.flink.api.common.state.v2.State;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.core.asyncprocessing.InternalAsyncFuture;
import org.apache.flink.runtime.asyncprocessing.AbstractStateIterator;
import org.apache.flink.runtime.asyncprocessing.AsyncRequestContainer;
import org.apache.flink.runtime.asyncprocessing.StateExecutor;
import org.apache.flink.runtime.asyncprocessing.StateRequest;
import org.apache.flink.runtime.asyncprocessing.StateRequestType;
import org.apache.flink.runtime.state.v2.AbstractKeyedState;

import io.slatedb.uniffi.Db;
import io.slatedb.uniffi.DbIterator;
import io.slatedb.uniffi.KeyRange;
import io.slatedb.uniffi.KeyValue;
import io.slatedb.uniffi.WriteBatch;
import io.slatedb.uniffi.WriteOptions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs batches of state requests against SlateDB: the piece that decides whether the backend keeps
 * up with Flink handing over up to {@code total-buffer-size} requests in flight. Reads fan out
 * through a semaphore-capped join of {@code CompletableFuture} gets, since SlateDB has no
 * {@code multiGet} (README §16.14 measured the shape); writes coalesce into one {@link WriteBatch}
 * per container with {@code awaitDurable=false}, deferring durability to the checkpoint flush since
 * waiting on it per write is dominated by SlateDB's flush-interval timer, not I/O (README §16.25).
 * Each batch runs reads, then writes, then iteration, in that order, so a read never misses an
 * earlier same-batch write and an append or map {@code clear()} costs one round trip instead of two.
 */
class SlateDbStateExecutor implements StateExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(SlateDbStateExecutor.class);

    /** Deferred durability. The checkpoint flush is what makes writes survive a crash. */
    private static final WriteOptions NON_DURABLE = new WriteOptions(false);

    /** Unbounded range for a prefix scan: {@code KeyRange} needs all four fields, and null means unbounded. */
    private static final KeyRange WHOLE_KEYSPACE = new KeyRange(null, false, null, false);

    /** Map entries per iteration page; the rest wait for an {@code ITERATOR_LOADING} request. ForSt uses the same number. */
    private static final int CACHE_SIZE_LIMIT = 128;

    /** How long {@link #shutdown()} waits for in-flight batches before giving up on them. */
    private static final Duration SHUTDOWN_DRAIN = Duration.ofSeconds(10);

    private final Db db;
    private final int maxInFlightReads;

    /** Caps concurrent SlateDB reads and scans across all in-flight batches. */
    private final Semaphore readPermits;

    /**
     * Where completion callbacks run; SlateDB's own futures complete on its internal runtime, and
     * doing Flink-side work there would block the native pollers.
     */
    private final ExecutorService callbackPool;

    private final AtomicInteger activeBatches = new AtomicInteger();

    private final AtomicReference<CompletableFuture<Void>> lastBatchSettled =
            new AtomicReference<>(CompletableFuture.completedFuture(null));
    private volatile boolean shutdown;

    SlateDbStateExecutor(Db db, int maxInFlightReads) {
        this.db = db;
        this.maxInFlightReads = maxInFlightReads;
        this.readPermits = new Semaphore(maxInFlightReads);
        this.callbackPool =
                Executors.newFixedThreadPool(
                        Math.max(2, Runtime.getRuntime().availableProcessors() / 2),
                        r -> {
                            Thread t = new Thread(r, "slatedb-state-callback");
                            t.setDaemon(true);
                            return t;
                        });
    }

    @Override
    public AsyncRequestContainer<StateRequest<?, ?, ?, ?>> createRequestContainer() {
        return new SlateDbRequestContainer();
    }

    @Override
    public CompletableFuture<Void> executeBatchRequests(
            AsyncRequestContainer<StateRequest<?, ?, ?, ?>> container) {
        SlateDbRequestContainer batch = (SlateDbRequestContainer) container;
        activeBatches.incrementAndGet();

        CompletableFuture<Void> done = new CompletableFuture<>();
        CompletableFuture<Void> earlierBatchesSettled =
                lastBatchSettled.getAndSet(done.handle((ignored, err) -> null));
        try {
            List<SlateDbRequestContainer> waves = splitIntoWaves(batch);
            runWaves(waves, 0, earlierBatchesSettled)
                    .whenComplete(
                            (ignored, err) -> {
                                activeBatches.decrementAndGet();
                                if (err == null) {
                                    done.complete(null);
                                } else if (shutdown) {
                                    // A cancelled job keeps handing the executor batches until the task thread
                                    // notices; logging these at error level would bury the real failure.
                                    LOG.debug("State request batch failed during shutdown", err);
                                    done.completeExceptionally(err);
                                } else {
                                    LOG.error("State request batch failed", err);
                                    done.completeExceptionally(err);
                                }
                            });
        } catch (Throwable t) {
            activeBatches.decrementAndGet();
            done.completeExceptionally(t);
        }
        return done;
    }

    /** Runs each wave's full read-then-write-then-iterate pass before starting the next. */
    private CompletableFuture<Void> runWaves(
            List<SlateDbRequestContainer> waves,
            int index,
            CompletableFuture<Void> earlierBatchesSettled) {
        if (index >= waves.size()) {
            return CompletableFuture.completedFuture(null);
        }
        SlateDbRequestContainer wave = waves.get(index);
        return readPhase(wave, earlierBatchesSettled)
                .thenCompose(ignored -> earlierBatchesSettled)
                .thenCompose(ignored -> writePhase(wave))
                .thenCompose(ignored -> iterationPhase(wave))
                .thenCompose(ignored -> runWaves(waves, index + 1, earlierBatchesSettled));
    }

    /**
     * Opt-in logging of a batch that split into waves. The split always runs regardless; this only
     * reports it. {@code -Dslatedb.batch.conflict.check=true}.
     */
    private static final boolean LOG_CONFLICTS =
            Boolean.getBoolean("slatedb.batch.conflict.check");

    /**
     * Cuts a batch into consecutive waves along arrival order (DESIGN-GAP-PLAN.md Phase 1): within one
     * wave, no two requests touch the same key or overlapping prefix unless both are
     * {@link #isPlainWrite}, since two plain writes to the same key already apply correctly in arrival
     * order inside one {@code WriteBatch}. Anything else touching the same key starts a new wave, so a
     * wave's reads never run before an earlier same-key write, and its read-modify-writes never see a
     * value a same-wave write was about to replace.
     *
     * <p>A conflict-free container returns unchanged as one wave, so the common case (group
     * aggregation, joins) pays no rebuild cost.
     */
    List<SlateDbRequestContainer> splitIntoWaves(SlateDbRequestContainer batch) throws Exception {
        List<StateRequest<?, ?, ?, ?>> order = batch.arrivalOrder;
        if (order.size() <= 1) {
            return Collections.singletonList(batch);
        }

        List<List<StateRequest<?, ?, ?, ?>>> waveGroups = new ArrayList<>();
        List<byte[]> currentTouches = new ArrayList<>();
        List<Boolean> currentPlain = new ArrayList<>();
        List<StateRequest<?, ?, ?, ?>> currentWave = new ArrayList<>();

        for (StateRequest<?, ?, ?, ?> request : order) {
            byte[] touch = touchOf(request);
            boolean plain = isPlainWrite(request);

            boolean conflict = false;
            for (int i = 0; i < currentTouches.size(); i++) {
                if ((plain && currentPlain.get(i))) {
                    continue;
                }
                if (overlaps(touch, currentTouches.get(i))) {
                    conflict = true;
                    break;
                }
            }

            if (conflict) {
                waveGroups.add(currentWave);
                currentWave = new ArrayList<>();
                currentTouches = new ArrayList<>();
                currentPlain = new ArrayList<>();
            }
            currentWave.add(request);
            currentTouches.add(touch);
            currentPlain.add(plain);
        }
        waveGroups.add(currentWave);

        if (waveGroups.size() == 1) {
            return Collections.singletonList(batch);
        }

        if (LOG_CONFLICTS) {
            LOG.info(
                    "Batch of {} requests split into {} waves on same-key/prefix conflicts",
                    order.size(),
                    waveGroups.size());
        }

        List<SlateDbRequestContainer> waves = new ArrayList<>(waveGroups.size());
        for (List<StateRequest<?, ?, ?, ?>> group : waveGroups) {
            SlateDbRequestContainer wave = new SlateDbRequestContainer();
            for (StateRequest<?, ?, ?, ?> request : group) {
                wave.offer(request);
            }
            waves.add(wave);
        }
        return waves;
    }

    private static byte[] touchOf(StateRequest<?, ?, ?, ?> request) throws Exception {
        return switch (request.getRequestType()) {
            case MAP_IS_EMPTY, MAP_ITER, MAP_ITER_KEY, MAP_ITER_VALUE, MAP_PUT_ALL, ITERATOR_LOADING ->
                    // The whole map's prefix, not MAP_PUT_ALL's individual entries: a coarser but safe
                    // over-approximation that can start an unneeded wave but never misses a real conflict.
                    mapTable(request).serializePrefix(request);
            case CLEAR ->
                    isMapClear(request)
                            ? mapTable(request).serializePrefix(request)
                            : table(request).serializeKey(request);
            default -> table(request).serializeKey(request);
        };
    }

    /** Whether one touch is a prefix of the other (or they are equal), in either direction. */
    private static boolean overlaps(byte[] a, byte[] b) {
        return startsWith(a, b) || startsWith(b, a);
    }

    private static boolean isPlainWrite(StateRequest<?, ?, ?, ?> request) {
        return switch (request.getRequestType()) {
            case VALUE_UPDATE, LIST_UPDATE, MAP_PUT, MAP_PUT_ALL, MAP_REMOVE, REDUCING_ADD, AGGREGATING_ADD ->
                    true;
            case CLEAR -> !isMapClear(request);
            default -> false;
        };
    }

    private CompletableFuture<Void> readPhase(
            SlateDbRequestContainer batch, CompletableFuture<Void> earlierBatchesSettled) {
        List<CompletableFuture<Void>> pending = new ArrayList<>();

        for (StateRequest<?, ?, ?, ?> request : batch.reads) {
            if (request.getRequestType() == StateRequestType.MAP_IS_EMPTY) {
                // Not a get: emptiness means "does anything exist under this prefix".
                pending.add(issueIsEmpty(request));
            } else {
                pending.add(issueGet(batch, request));
            }
        }
        for (StateRequest<?, ?, ?, ?> write : batch.writes) {
            if (SlateDbRequestContainer.needsReadBeforeWrite(write.getRequestType())) {
                // Read-modify-write needs the current blob before the write batch is built.
                earlierBatchesSettled.join();
                pending.add(issueReadForWrite(batch, write));
            } else if (isMapClear(write)) {
                // A map lives across many keys, so clearing it means finding out which ones exist.
                earlierBatchesSettled.join();
                pending.add(issueClearScan(batch, write));
            }
        }

        if (pending.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        return allOf(pending);
    }

    /** A get whose result completes the request's own future. */
    private CompletableFuture<Void> issueGet(
            SlateDbRequestContainer batch, StateRequest<?, ?, ?, ?> request) {
        return withPermit(
                request,
                () -> {
                    SlateDbInnerTable<?> table = table(request);
                    byte[] key = table.serializeKey(request);
                    traceRequest(batch, request, key, -1);
                    return db.get(key)
                            .thenAcceptAsync(
                                    bytes -> {
                                        try {
                                            completeRead(request, table, bytes);
                                        } catch (Exception e) {
                                            throw new CompletionException(e);
                                        }
                                    },
                                    callbackPool);
                });
    }

    /** A get the write phase consumes. The request's own future completes after the write commits. */
    private CompletableFuture<Void> issueReadForWrite(
            SlateDbRequestContainer batch, StateRequest<?, ?, ?, ?> request) {
        return withPermit(
                request,
                () -> {
                    byte[] key = table(request).serializeKey(request);
                    traceRequest(batch, request, key, -1);
                    return db.get(key)
                            .thenAcceptAsync(
                                    bytes -> batch.resolved.put(request, bytes), callbackPool);
                });
    }

    @SuppressWarnings("unchecked")
    private void completeRead(
            StateRequest<?, ?, ?, ?> request, SlateDbInnerTable<?> table, byte[] bytes)
            throws Exception {
        InternalAsyncFuture<Object> future = (InternalAsyncFuture<Object>) request.getFuture();

        switch (request.getRequestType()) {
            case VALUE_GET, REDUCING_GET, AGGREGATING_GET ->
                    // Missing key reads as null ("unset"). Aggregating state returns the accumulator
                    // here; Flink applies getResult() on top of it.
                    future.complete(bytes == null ? null : table.deserializeValue(bytes));

            case MAP_GET ->
                    // Absent and present-but-null both read as null, which is what MapState.get promises.
                    future.complete(bytes == null ? null : table.deserializeValue(bytes));

            case MAP_CONTAINS ->
                    // Presence of the key, not of a value: put(k, null) still counts as contained.
                    future.complete(bytes != null);

            case LIST_GET -> {
                // Unset reads as empty, not null, since user code iterates the result; the whole list
                // already arrived, so hasNextLoading() is false from the start. Must extend
                // AbstractStateIterator, not CompleteStateIterator: sync get() drains through Flink's
                // SyncIteratorWrapper, which only calls onNextSync for an `instanceof AbstractStateIterator`
                // iterator. A CompleteStateIterator reads as silently empty under sync get(), even though
                // asyncGet() bypasses SyncIteratorWrapper and works fine with it.
                Collection<Object> elements =
                        bytes == null
                                ? Collections.emptyList()
                                : (List<Object>) table.deserializeValue(bytes);
                future.complete(
                        new AbstractStateIterator<Object>(
                                request.getState(),
                                request.getRequestType(),
                                ((AbstractKeyedState<?, ?, ?>) request.getState())
                                        .getStateRequestHandler(),
                                elements) {
                            @Override
                            public boolean hasNextLoading() {
                                return false;
                            }

                            @Override
                            protected Object nextPayloadForContinuousLoading() {
                                throw new UnsupportedOperationException(
                                        "LIST_GET result is already complete");
                            }
                        });
            }

            default ->
                    throw new UnsupportedOperationException(
                            "Read not implemented for " + request.getRequestType());
        }
    }

    /** {@code MAP_IS_EMPTY}: one step of a prefix scan is enough to answer it. */
    private CompletableFuture<Void> issueIsEmpty(StateRequest<?, ?, ?, ?> request) {
        return withPermit(
                request,
                () -> {
                    byte[] prefix = mapTable(request).serializePrefix(request);
                    return db.scanPrefix(prefix, WHOLE_KEYSPACE)
                            .thenComposeAsync(
                                    iterator ->
                                            iterator.next(callbackPool)
                                                    .whenComplete((kv, err) -> iterator.close())
                                                    .thenAccept(
                                                            first ->
                                                                    complete(
                                                                            request,
                                                                            first == null)),
                                    callbackPool);
                });
    }

    /**
     * Collects the keys a map {@code clear()} has to delete: SlateDB has no range delete, so keys are
     * named one at a time. The scan runs in the read phase; the write phase turns the result into
     * deletes. A very large map costs memory and write-batch entries in proportion to its size.
     */
    private CompletableFuture<Void> issueClearScan(
            SlateDbRequestContainer batch, StateRequest<?, ?, ?, ?> request) {
        return withPermit(
                request,
                () -> {
                    byte[] prefix = mapTable(request).serializePrefix(request);
                    List<byte[]> keys = new ArrayList<>();
                    return db.scanPrefix(prefix, WHOLE_KEYSPACE)
                            .thenComposeAsync(
                                    iterator ->
                                            collectKeys(iterator, keys)
                                                    .whenComplete((v, err) -> iterator.close()),
                                    callbackPool)
                            .thenRun(() -> batch.resolved.put(request, keys));
                });
    }

    /** Reads a scan to its end, keeping only the keys. */
    private CompletableFuture<Void> collectKeys(DbIterator iterator, List<byte[]> out) {
        return iterator.next(callbackPool)
                .thenComposeAsync(
                        kv -> {
                            if (kv == null) {
                                return CompletableFuture.<Void>completedFuture(null);
                            }
                            out.add(kv.key());
                            return collectKeys(iterator, out);
                        },
                        callbackPool);
    }

    private CompletableFuture<Void> writePhase(SlateDbRequestContainer batch) {
        if (batch.writes.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }

        WriteBatch wb = new WriteBatch();
        // Keys this batch already touched, so a same-batch clear() can also drop entries an earlier
        // request in this batch wrote; the scan behind clear() ran before those committed.
        List<byte[]> touched = new ArrayList<>();
        int mutations = 0;
        try {
            for (StateRequest<?, ?, ?, ?> request : batch.writes) {
                mutations += addToBatch(batch, wb, request, touched);
            }
        } catch (Throwable t) {
            wb.close();
            failAll(batch.writes, t);
            return CompletableFuture.failedFuture(t);
        }

        if (mutations == 0) {
            // Every write was a no-op (clear of an empty map, putAll of an empty map); committing an
            // empty batch would be a round trip for nothing.
            wb.close();
            completeAll(batch.writes);
            return CompletableFuture.completedFuture(null);
        }

        return db.writeWithOptions(wb, NON_DURABLE)
                .handleAsync(
                        (handle, err) -> {
                            wb.close();
                            if (err != null) {
                                failAll(batch.writes, err);
                                throw new CompletionException(err);
                            }
                            completeAll(batch.writes);
                            return (Void) null;
                        },
                        callbackPool);
    }

    @SuppressWarnings("unchecked")
    private int addToBatch(
            SlateDbRequestContainer batch,
            WriteBatch wb,
            StateRequest<?, ?, ?, ?> request,
            List<byte[]> touched)
            throws Exception {
        SlateDbInnerTable<Object> table = (SlateDbInnerTable<Object>) table(request);
        if (SlateDbRequestContainer.TRACE) {
            // A second serializeKey purely for the trace line: no single point before this switch has
            // every case's key already computed.
            traceRequest(batch, request, table.serializeKey(request), -1);
        }

        return switch (request.getRequestType()) {
            case CLEAR -> {
                if (isMapClear(request)) {
                    yield clearMap(batch, wb, request, touched);
                }
                yield mutate(wb, touched, table.serializeKey(request), null);
            }

            case VALUE_UPDATE, REDUCING_ADD, AGGREGATING_ADD -> {
                // update(null) erases, same as clear(). REDUCING_ADD/AGGREGATING_ADD arrive already folded,
                // since AbstractReducingState/AbstractAggregatingState read the old value and apply the
                // function themselves; a null here means mergeNamespaces is emptying a source namespace.
                Object payload = request.getPayload();
                yield mutate(
                        wb,
                        touched,
                        table.serializeKey(request),
                        payload == null ? null : table.serializeValue(payload));
            }

            case LIST_UPDATE -> {
                List<Object> list = (List<Object>) request.getPayload();
                boolean empty = list == null || list.isEmpty();
                yield mutate(
                        wb,
                        touched,
                        table.serializeKey(request),
                        empty ? null : table.serializeValue(list));
            }

            case LIST_ADD, LIST_ADD_ALL -> {
                // The read phase left the current blob in the container. Canonical list format has no
                // whole-list envelope, so appending is a byte splice, not a decode-merge-reencode
                // (MIGRATION-PLAN.md Phase 1).
                byte[] current = (byte[]) batch.resolved.remove(request);
                List<Object> newElements =
                        request.getRequestType() == StateRequestType.LIST_ADD
                                ? List.of(request.getPayload())
                                : (List<Object>) request.getPayload();
                yield mutate(
                        wb,
                        touched,
                        table.serializeKey(request),
                        listTable(request).appendSerialized(current, newElements));
            }

            case MAP_PUT -> {
                Tuple2<Object, Object> entry = (Tuple2<Object, Object>) request.getPayload();
                // put(k, null) is a present entry holding null, not a removal; contains(k) must still
                // answer true. The value encoding's null flag is what makes that possible.
                yield mutate(wb, touched, table.serializeKey(request), table.serializeValue(entry.f1));
            }

            case MAP_REMOVE -> mutate(wb, touched, table.serializeKey(request), null);

            case MAP_PUT_ALL -> {
                SlateDbMapTable<Object, Object> map = mapTable(request);
                Map<Object, Object> entries = (Map<Object, Object>) request.getPayload();
                if (entries == null || entries.isEmpty()) {
                    yield 0;
                } else {
                    for (Map.Entry<Object, Object> e : entries.entrySet()) {
                        mutate(
                                wb,
                                touched,
                                map.serializeKeyWithUserKey(request, e.getKey()),
                                map.serializeValue(e.getValue()));
                    }
                    yield entries.size();
                }
            }

            default ->
                    throw new UnsupportedOperationException(
                            "Write not implemented for " + request.getRequestType());
        };
    }

    /** One mutation. A null value is a delete. Always returns 1, to keep the callers short. */
    private static int mutate(WriteBatch wb, List<byte[]> touched, byte[] key, byte[] value)
            throws Exception {
        if (value == null) {
            wb.delete(key);
        } else {
            wb.put(key, value);
        }
        touched.add(key);
        return 1;
    }

    /** Turns a map {@code clear()} into one delete per entry. */
    private int clearMap(
            SlateDbRequestContainer batch,
            WriteBatch wb,
            StateRequest<?, ?, ?, ?> request,
            List<byte[]> touched)
            throws Exception {
        @SuppressWarnings("unchecked")
        List<byte[]> scanned = (List<byte[]>) batch.resolved.remove(request);
        byte[] prefix = mapTable(request).serializePrefix(request);

        int count = 0;
        if (scanned != null) {
            for (byte[] key : scanned) {
                wb.delete(key);
                count++;
            }
        }
        // Also covers this same batch's own writes under the prefix, which the scan couldn't see;
        // those keys are already in `touched`.
        for (byte[] earlier : touched) {
            if (startsWith(earlier, prefix)) {
                wb.delete(earlier);
                count++;
            }
        }
        return count;
    }

    private CompletableFuture<Void> iterationPhase(SlateDbRequestContainer batch) {
        if (batch.iterations.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        List<CompletableFuture<Void>> pending = new ArrayList<>(batch.iterations.size());
        for (StateRequest<?, ?, ?, ?> request : batch.iterations) {
            pending.add(issueIteration(request));
        }
        return allOf(pending);
    }

    /**
     * One page of a map scan. A fresh {@code MAP_ITER*} request opens a prefix scan; an
     * {@code ITERATOR_LOADING} request carries an earlier page's still-open {@link DbIterator} and
     * continues from there. Each page holds at most {@link #CACHE_SIZE_LIMIT} entries.
     *
     * <p>A full page leaves the iterator open and reports more to come, even if the map ended exactly
     * there: SlateDB's iterator has no {@code isValid()}, so confirming that would cost an extra
     * {@code next()} call. The price of not checking is one more request that returns an empty page,
     * which Flink already handles.
     */
    private CompletableFuture<Void> issueIteration(StateRequest<?, ?, ?, ?> request) {
        return withPermit(
                request,
                () -> {
                    SlateDbMapTable<Object, Object> table = mapTable(request);

                    StateRequestType type = request.getRequestType();
                    SlateDbMapIterator.Continuation from = null;
                    if (type == StateRequestType.ITERATOR_LOADING) {
                        from = (SlateDbMapIterator.Continuation) request.getPayload();
                        type = from.originalRequestType;
                    }
                    final StateRequestType originalType = type;

                    final int userKeyOffset;
                    final CompletableFuture<DbIterator> opened;
                    if (from == null) {
                        byte[] prefix = table.serializePrefix(request);
                        userKeyOffset = prefix.length;
                        opened = db.scanPrefix(prefix, WHOLE_KEYSPACE);
                    } else {
                        userKeyOffset = from.userKeyOffset;
                        opened = CompletableFuture.completedFuture(from.dbIterator);
                    }

                    return opened.thenComposeAsync(
                            iterator -> {
                                List<KeyValue> page = new ArrayList<>(CACHE_SIZE_LIMIT);
                                return collectPage(iterator, page)
                                        .thenAccept(
                                                atEnd -> {
                                                    if (atEnd) {
                                                        iterator.close();
                                                    }
                                                    try {
                                                        completeIteration(
                                                                request,
                                                                table,
                                                                originalType,
                                                                page,
                                                                userKeyOffset,
                                                                atEnd,
                                                                atEnd ? null : iterator);
                                                    } catch (Exception e) {
                                                        throw new CompletionException(e);
                                                    }
                                                });
                            },
                            callbackPool);
                });
    }

    /** Reads up to {@link #CACHE_SIZE_LIMIT} entries. True means the scan ran out. */
    private CompletableFuture<Boolean> collectPage(DbIterator iterator, List<KeyValue> page) {
        if (page.size() >= CACHE_SIZE_LIMIT) {
            return CompletableFuture.completedFuture(false);
        }
        return iterator.next(callbackPool)
                .thenComposeAsync(
                        kv -> {
                            if (kv == null) {
                                return CompletableFuture.completedFuture(true);
                            }
                            page.add(kv);
                            return collectPage(iterator, page);
                        },
                        callbackPool);
    }

    private void completeIteration(
            StateRequest<?, ?, ?, ?> request,
            SlateDbMapTable<Object, Object> table,
            StateRequestType originalType,
            List<KeyValue> page,
            int userKeyOffset,
            boolean atEnd,
            DbIterator remaining)
            throws Exception {
        Collection<Object> elements = new ArrayList<>(page.size());
        for (KeyValue kv : page) {
            switch (originalType) {
                case MAP_ITER ->
                        elements.add(
                                new AbstractMap.SimpleEntry<>(
                                        table.deserializeUserKey(kv.key(), userKeyOffset),
                                        table.deserializeValue(kv.value())));
                case MAP_ITER_KEY -> elements.add(table.deserializeUserKey(kv.key(), userKeyOffset));
                case MAP_ITER_VALUE -> elements.add(table.deserializeValue(kv.value()));
                default ->
                        throw new UnsupportedOperationException(
                                "Iteration not implemented for " + originalType);
            }
        }

        complete(
                request,
                new SlateDbMapIterator<>(
                        (State) request.getState(),
                        originalType,
                        table.getStateRequestHandler(),
                        elements,
                        atEnd,
                        remaining,
                        userKeyOffset));
    }

    /**
     * The blocking path: sync points and non-async state access route here, as slow as a remote-store
     * round trip looks. Exists because the contract requires it.
     */
    @Override
    public void executeRequestSync(StateRequest<?, ?, ?, ?> request) {
        SlateDbRequestContainer single = new SlateDbRequestContainer();
        single.offer(request);
        try {
            executeBatchRequests(single).get(5, TimeUnit.MINUTES);
        } catch (Exception e) {
            throw new RuntimeException("Synchronous state request failed", e);
        }
    }

    /** Backpressure signal. True once every read permit is taken. */
    @Override
    public boolean fullyLoaded() {
        return readPermits.availablePermits() == 0;
    }

    /**
     * Stops taking work and waits for what is already in flight. The wait matters: the caller shuts the
     * database down next, and a batch still committing when that happens fails with "db is closed". A
     * dropped write on a cancelled job only warns, but the same race on a graceful stop would lose a
     * write the operator believed was accepted.
     *
     * <p>Bounded, so a batch blocked on a store that stopped answering can't hold cancellation open
     * forever; giving up is logged, not thrown, since shutdown is already the unwinding path.
     */
    @Override
    public void shutdown() {
        shutdown = true;
        long deadline = System.nanoTime() + SHUTDOWN_DRAIN.toNanos();
        while (activeBatches.get() > 0 && System.nanoTime() < deadline) {
            try {
                Thread.sleep(5);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        int stragglers = activeBatches.get();
        callbackPool.shutdown();
        if (stragglers > 0) {
            LOG.warn(
                    "SlateDB state executor shut down with {} batches still in flight after {}. "
                            + "Their writes may not have reached the database.",
                    stragglers,
                    SHUTDOWN_DRAIN);
        } else {
            LOG.info(
                    "SlateDB state executor shut down, all batches drained ({} read permits configured)",
                    maxInFlightReads);
        }
    }

    boolean isShutdown() {
        return shutdown;
    }

    /**
     * Reads held right now, out of {@code max-in-flight-reads}; this pinned at the limit is what
     * {@link #fullyLoaded()} reports to Flink as backpressure.
     */
    int readsInFlight() {
        return maxInFlightReads - readPermits.availablePermits();
    }

    /** Request batches the executor has taken and not yet finished. */
    int batchesInFlight() {
        return activeBatches.get();
    }

    /** What a read-ish step does once it holds a permit. */
    private interface PermittedRead {
        CompletableFuture<Void> run() throws Exception;
    }

    /**
     * Runs one read, scan, or iteration under a permit; releases it no matter what and fails the
     * request if the work does. Every read path needs this, and the release must happen exactly once
     * even when serialization throws before any future exists.
     */
    private CompletableFuture<Void> withPermit(
            StateRequest<?, ?, ?, ?> request, PermittedRead work) {
        try {
            readPermits.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(request, e);
            return CompletableFuture.failedFuture(e);
        }

        CompletableFuture<Void> started;
        try {
            started = work.run();
        } catch (Throwable t) {
            readPermits.release();
            fail(request, t);
            return CompletableFuture.failedFuture(t);
        }

        return started.whenComplete(
                (ignored, err) -> {
                    readPermits.release();
                    if (err != null) {
                        fail(request, err);
                    }
                });
    }

    private static CompletableFuture<Void> allOf(List<CompletableFuture<Void>> futures) {
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]));
    }

    private static SlateDbInnerTable<?> table(StateRequest<?, ?, ?, ?> request) {
        Object state = request.getState();
        if (!(state instanceof SlateDbInnerTable<?> table)) {
            throw new IllegalStateException(
                    "State " + state + " is not backed by SlateDB: " + state.getClass());
        }
        return table;
    }

    @SuppressWarnings("unchecked")
    private static SlateDbMapTable<Object, Object> mapTable(StateRequest<?, ?, ?, ?> request) {
        Object state = request.getState();
        if (!(state instanceof SlateDbMapTable<?, ?> table)) {
            throw new IllegalStateException(
                    "Request " + request.getRequestType() + " needs a map state, got " + state);
        }
        return (SlateDbMapTable<Object, Object>) table;
    }

    @SuppressWarnings("unchecked")
    private static SlateDbListTable<Object> listTable(StateRequest<?, ?, ?, ?> request) {
        Object state = request.getState();
        if (!(state instanceof SlateDbListTable<?> table)) {
            throw new IllegalStateException(
                    "Request " + request.getRequestType() + " needs a list state, got " + state);
        }
        return (SlateDbListTable<Object>) table;
    }

    private static boolean isMapClear(StateRequest<?, ?, ?, ?> request) {
        return request.getRequestType() == StateRequestType.CLEAR
                && request.getState() instanceof SlateDbMapTable;
    }

    /**
     * One trace line per request, at the point its key was just serialized, when
     * {@code -Dslatedb.trace.state-requests} is set (WINDOW-AGG-FIX-PLAN.md step 2).
     *
     * <p>{@code ns} is {@code request.getNamespace()} read before a namespaced state substitutes its
     * default for an absent one, so {@code nsWasNull=true} means this request truly carried none
     * (unexpected outside a {@code VoidNamespace} state, plan §3 H1), and a get/update pair can be
     * compared on the same raw value to catch an upstream mismatch (plan §3 H3).
     *
     * <p>{@code valueBytes} is always -1 here: {@link #addToBatch} has no single value shape shared by
     * every request type at this point. {@code SlateDbWindowStateDump} (step 3) reads the real on-disk
     * sizes instead.
     */
    private static void traceRequest(
            SlateDbRequestContainer batch, StateRequest<?, ?, ?, ?> request, byte[] key, int valueBytes) {
        if (!SlateDbRequestContainer.TRACE) {
            return;
        }
        Object ns = request.getNamespace();
        LOG.info(
                "seq={} container={} type={} state={} kg={} key={} ns={} nsWasNull={} valueBytes={} ctx={}",
                batch.traceSeqOf(request),
                batch.containerId,
                request.getRequestType(),
                table(request).getStateId(),
                request.getRecordContext().getKeyGroup(),
                hex(key, 16),
                ns,
                ns == null,
                valueBytes,
                System.identityHashCode(request.getRecordContext()));
    }

    private static final HexFormat HEX = HexFormat.of();

    private static String hex(byte[] bytes, int max) {
        int n = Math.min(bytes.length, max);
        String encoded = HEX.formatHex(bytes, 0, n);
        return bytes.length > max ? encoded + "..." : encoded;
    }

    private static boolean startsWith(byte[] key, byte[] prefix) {
        if (key.length < prefix.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (key[i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    @SuppressWarnings("unchecked")
    private static void complete(StateRequest<?, ?, ?, ?> request, Object value) {
        ((InternalAsyncFuture<Object>) request.getFuture()).complete(value);
    }

    private static void completeAll(List<StateRequest<?, ?, ?, ?>> requests) {
        for (StateRequest<?, ?, ?, ?> request : requests) {
            complete(request, null);
        }
    }

    private static void fail(StateRequest<?, ?, ?, ?> request, Throwable error) {
        request.getFuture()
                .completeExceptionally("SlateDB " + request.getRequestType() + " failed", error);
    }

    private static void failAll(List<StateRequest<?, ?, ?, ?>> requests, Throwable error) {
        for (StateRequest<?, ?, ?, ?> request : requests) {
            fail(request, error);
        }
    }
}
