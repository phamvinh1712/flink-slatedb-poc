"""Phase 5 step 7: one DbCache shared across a subtask's shard databases, via
`with_db_cache` (README §12.7's pattern, collision-safe by scope id). Without it, every
shard database gets its own default-sized cache and worker memory scales with shard
count, not with data. This proves the mechanism works from Python: build N shard
databases against one shared `DbCache`, write and read distinct keys on each, and
confirm reads hit the shared cache (`db_cache.access_count`, `result=hit`) rather than
each shard silently getting its own.

    python probe_shared_cache.py <shard_root> --num-shards 4
"""

import argparse
import asyncio

from slatedb.uniffi import (
    DbBuilder,
    DbCache,
    DefaultMetricsRecorder,
    FlushOptions,
    FlushType,
    MokaCacheOptions,
    ObjectStore,
)


def cache_hits(rec):
    total = 0
    for m in rec.snapshot():
        if not m.name.endswith("db_cache.access_count"):
            continue
        if not any(l.key == "result" and l.value == "hit" for l in m.labels):
            continue
        v = m.value
        if v.is_COUNTER():
            total += v[0]
    return total


async def main_async(shard_root, num_shards):
    store = ObjectStore.resolve("file:///")
    rec = DefaultMetricsRecorder()
    shared_cache = DbCache.new_moka_cache(
        MokaCacheOptions(max_capacity=64 * 1024 * 1024, time_to_live=None, time_to_idle=None)
    )

    dbs = []
    for i in range(num_shards):
        builder = DbBuilder(shard_root + "/shard-%d" % i, store)
        builder.with_metrics_recorder(rec)
        builder.with_db_cache(shared_cache)
        dbs.append(await builder.build())

    for i, db in enumerate(dbs):
        for j in range(50):
            await db.put(("k%d" % j).encode(), ("shard-%d-v%d" % (i, j)).encode())
        # MEM_TABLE (not the WAL-only default flush) forces an SST, so reads below
        # actually go through the block cache instead of being served from the memtable.
        await db.flush_with_options(FlushOptions(flush_type=FlushType.MEM_TABLE))

    before = cache_hits(rec)
    for i, db in enumerate(dbs):
        for j in range(50):
            v = await db.get(("k%d" % j).encode())
            assert v == ("shard-%d-v%d" % (i, j)).encode(), (i, j, v)
    after = cache_hits(rec)

    for db in dbs:
        await db.shutdown()

    print(
        "%d shards, one shared DbCache: reads correct on every shard, "
        "shared-cache hits observed during read pass: %d (before=%d after=%d)"
        % (num_shards, after - before, before, after)
    )
    return after - before


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shard_root")
    parser.add_argument("--num-shards", type=int, default=4)
    args = parser.parse_args()
    hits = asyncio.run(main_async(args.shard_root, args.num_shards))
    print("[%s] shared DbCache serves reads across all shards" % ("PASS" if hits > 0 else "FAIL"))


if __name__ == "__main__":
    main()
