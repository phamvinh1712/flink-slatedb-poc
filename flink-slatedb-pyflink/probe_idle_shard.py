"""Phase 5 step 6: idle-shard object-store request cost. Python port of the existing
Java prior art, `SlateDbIdleShardParkE2E` (`flink-slatedb-e2e`), which could not be run
here directly -- it requires JDK 22+ and only Temurin 17 is installed on this machine.
The metrics recorder is bound in the Python package too, so the same measurement (A1/A2
from the Java test: idle-open request rate vs. a parked/closed shard's zero) is
reproduced directly rather than skipped.

    python probe_idle_shard.py <shard_root> --idle-seconds 6 --num-shards 16
"""

import argparse
import asyncio
import time

from slatedb.uniffi import DbBuilder, DefaultMetricsRecorder, FlushOptions, FlushType, ObjectStore


def requests(rec):
    total = 0
    for m in rec.snapshot():
        if not m.name.endswith("object_store.request_count"):
            continue
        v = m.value
        if v.is_COUNTER():
            total += v[0]
    return total


async def main_async(shard_root, idle_seconds, num_shards):
    store = ObjectStore.resolve("file:///")
    rec = DefaultMetricsRecorder()

    builder = DbBuilder(shard_root + "/idle-probe", store)
    builder.with_metrics_recorder(rec)
    db = await builder.build()

    for i in range(300):
        await db.put(("k%d" % i).encode(), ("v%d" % i).encode())
    await db.flush_with_options(FlushOptions(flush_type=FlushType.MEM_TABLE))
    await asyncio.sleep(0.5)

    before = requests(rec)
    await asyncio.sleep(idle_seconds)
    idle_open = requests(rec) - before
    rate = idle_open * 1.0 / idle_seconds
    print("OPEN + idle: %d requests in %ds = %.2f req/s" % (idle_open, idle_seconds, rate))

    await db.shutdown()

    at_park = requests(rec)
    await asyncio.sleep(idle_seconds)
    idle_parked = requests(rec) - at_park
    print("PARKED (shutdown+close): %d requests in %ds" % (idle_parked, idle_seconds))

    for n in (num_shards,):
        all_open = n * rate
        one_active = rate
        cut = 100.0 * (all_open - one_active) / all_open if all_open else 0.0
        print(
            "projection N=%d: all open %.1f req/s, 1 active + %d parked %.1f req/s (%.0f%% cut)"
            % (n, all_open, n - 1, one_active, cut)
        )

    return rate, idle_parked


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shard_root")
    parser.add_argument("--idle-seconds", type=int, default=6)
    parser.add_argument("--num-shards", type=int, default=16)
    args = parser.parse_args()
    rate, idle_parked = asyncio.run(main_async(args.shard_root, args.idle_seconds, args.num_shards))
    print(
        "[%s] idle open shard burns requests, parked shard burns none"
        % ("PASS" if rate > 0 and idle_parked == 0 else "FAIL")
    )


if __name__ == "__main__":
    main()
