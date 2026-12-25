"""Phase 4 step 2c: the durable floor. Measures a single durable put's latency
distribution, then the drain time of a same-key burst of K durable puts issued back to
back (the chain's worst case: each one waits for the previous, §3e), for K in the given
list. Then repeats the burst under a lower flush_interval, and compares against
await_durable=False plus an explicit FlushType.WAL per event.

    python probe_durable_floor.py <shard_root> --burst-sizes 10,100,1000
"""

import argparse
import asyncio
import time

from slatedb.uniffi import (
    DbBuilder,
    FlushOptions,
    FlushType,
    ObjectStore,
    PutOptions,
    Settings,
    Ttl,
    WriteOptions,
)


async def single_put_distribution(db, n=20):
    samples = []
    for i in range(n):
        start = time.perf_counter()
        await db.put_with_options(
            ("floor-%d" % i).encode(), b"v", PutOptions(ttl=Ttl.NO_EXPIRY()),
            WriteOptions(await_durable=True),
        )
        samples.append(time.perf_counter() - start)
    samples.sort()
    return samples


async def burst_drain(db, key_prefix, k, durable=True, force_wal=False):
    start = time.perf_counter()
    for i in range(k):
        await db.put_with_options(
            ("%s-%d" % (key_prefix, i)).encode(), b"v", PutOptions(ttl=Ttl.NO_EXPIRY()),
            WriteOptions(await_durable=durable),
        )
        if force_wal:
            await db.flush_with_options(FlushOptions(flush_type=FlushType.WAL))
    return time.perf_counter() - start


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shard_root")
    parser.add_argument("--burst-sizes", default="10,100,1000")
    args = parser.parse_args()
    burst_sizes = [int(x) for x in args.burst_sizes.split(",")]
    store = ObjectStore.resolve("file:///")

    print("--- single durable put, default flush_interval (100ms) ---")
    db = await DbBuilder(args.shard_root + "/default", store).build()
    samples = await single_put_distribution(db)
    n = len(samples)
    print(
        "n=%d mean=%.4f p50=%.4f p99=%.4f max=%.4f"
        % (n, sum(samples) / n, samples[n // 2], samples[int(n * 0.99)], samples[-1])
    )

    print("--- same-key burst drain, default flush_interval, await_durable=True ---")
    for k in burst_sizes:
        elapsed = await burst_drain(db, "burst-default-%d" % k, k, durable=True)
        print("K=%d drain_seconds=%.4f per_event=%.4f" % (k, elapsed, elapsed / k))
    await db.shutdown()

    print("--- same-key burst drain, flush_interval=5ms, await_durable=True ---")
    settings = Settings.default()
    settings.set("flush_interval", '"5ms"')
    builder = DbBuilder(args.shard_root + "/fast-flush", store)
    builder.with_settings(settings)
    db_fast = await builder.build()
    for k in burst_sizes:
        elapsed = await burst_drain(db_fast, "burst-fast-%d" % k, k, durable=True)
        print("K=%d drain_seconds=%.4f per_event=%.4f" % (k, elapsed, elapsed / k))
    await db_fast.shutdown()

    print("--- same-key burst drain, await_durable=False + forced FlushType.WAL per event ---")
    db_forced = await DbBuilder(args.shard_root + "/forced-wal", store).build()
    for k in burst_sizes:
        elapsed = await burst_drain(db_forced, "burst-forced-%d" % k, k, durable=False, force_wal=True)
        print("K=%d drain_seconds=%.4f per_event=%.4f" % (k, elapsed, elapsed / k))
    await db_forced.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
