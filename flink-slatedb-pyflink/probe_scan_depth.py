"""Phase 4 step 2b: seed one key with N children, then measure the scan-plus-decode
latency the join's own _step pays to read that key's full array back, for N in the given
depth list. No Flink -- this isolates the read-path cost from the rest of the pipeline.

    python probe_scan_depth.py <shard_root> --depths 10,100,1000,10000
"""

import argparse
import asyncio
import time

from slatedb.uniffi import DbBuilder, FlushOptions, FlushType, ObjectStore, PutOptions, Ttl, WriteOptions

from slatedb_join_job import child_key, child_range, decode_child_record_id


async def seed_and_measure(shard_root, depths):
    store = ObjectStore.resolve("file:///")
    db = await DbBuilder(shard_root, store).build()
    join_key = "hot"
    written = 0
    results = []
    for depth in depths:
        # Bulk-seed with non-durable writes: seeding is setup for the scan
        # measurement below, not the thing being measured (the durable floor is
        # measured separately in step 2c). One explicit flush per depth makes the
        # writes visible without paying a WAL round trip per put.
        while written < depth:
            await db.put_with_options(
                child_key(join_key, written, written),
                b"x" * 100,
                PutOptions(ttl=Ttl.NO_EXPIRY()),
                WriteOptions(await_durable=False),
            )
            written += 1
        await db.flush_with_options(FlushOptions(flush_type=FlushType.MEM_TABLE))
        # measure a cold-ish scan: 3 samples, report the median
        samples = []
        for _ in range(3):
            start = time.perf_counter()
            ids = []
            it = await db.scan(child_range(join_key))
            while (kv := await it.next()) is not None:
                ids.append(decode_child_record_id(kv.key))
            samples.append(time.perf_counter() - start)
        assert len(ids) == depth, "expected %d children, scanned %d" % (depth, len(ids))
        samples.sort()
        results.append((depth, samples[len(samples) // 2]))
        print("depth=%d median_scan_seconds=%.4f samples=%s" % (depth, samples[len(samples) // 2], samples))
    await db.shutdown()
    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shard_root")
    parser.add_argument("--depths", default="10,100,1000,10000")
    args = parser.parse_args()
    depths = [int(x) for x in args.depths.split(",")]
    asyncio.run(seed_and_measure(args.shard_root, depths))


if __name__ == "__main__":
    main()
