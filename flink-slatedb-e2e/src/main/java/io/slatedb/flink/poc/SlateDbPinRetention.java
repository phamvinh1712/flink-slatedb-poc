package io.slatedb.flink.poc;

import io.slatedb.uniffi.Admin;

import java.util.NavigableMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * MANUAL-KEYED-FUNCTION-PLAN.md 5b: nothing ever deletes a pin, so storage and {@code listCheckpoints}
 * cost both grow without bound for the life of the job. Keeps the newest K named pins per shard.
 *
 * Tracks a shard's own created pins by raw (pre-lineage-base) Flink checkpoint id, not by the
 * lineage-adjusted id the pin is named with. The plan states the eviction rule against that absolute
 * name (parsed id at or below {@code lineageBase + N - K}), but lineageBase is one constant added to
 * every pin a single attempt creates for a shard, so it cancels out: {@code (base+id) <= base+N-K} iff
 * {@code id <= N-K}. Comparing raw ids directly gives the identical eviction set without this class
 * needing to know lineageBase, or re-listing and re-parsing pin names on every completion.
 */
final class SlateDbPinRetention {

    private SlateDbPinRetention() {}

    private static <T> T await(CompletableFuture<T> f) {
        try { return f.get(60, TimeUnit.SECONDS); } catch (Exception e) { throw new RuntimeException(e); }
    }

    /**
     * Deletes every entry in {@code tracked} keyed at or below {@code rawCheckpointId - k}, removing it
     * from {@code tracked} too. Returns how many it deleted.
     *
     * K must be at least {@code state.checkpoints.num-retained}. Flink can restore from any of that
     * many externalized checkpoints, so a smaller K would delete the pin behind one of them while its
     * own {@code _metadata} still points at it.
     */
    static int evict(Admin admin, NavigableMap<Long, String> tracked, long rawCheckpointId, int k) throws Exception {
        long threshold = rawCheckpointId - k;
        NavigableMap<Long, String> stale = tracked.headMap(threshold, true);
        int evicted = stale.size();
        for (String slateCheckpointId : stale.values()) {
            await(admin.deleteCheckpoint(slateCheckpointId));
        }
        stale.clear();
        return evicted;
    }
}
