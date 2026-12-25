"""Phase 5 step 2: the storage curve and parent-version reclaim. Two legs:

1. Ingest records in batches, flushing to SSTs after each batch, and record bytes on
   disk in the object store against records ingested -- the growth curve.
2. Overwrite the SAME parent key repeatedly (the only place anything is ever reclaimed
   in this design, since the child array only grows), with `compactor_options` and
   `garbage_collector_options` both tightened from their multi-minute defaults so the
   reclaim is observable inside a test run rather than needing a 5-minute wait --
   flagged explicitly, since the default `min_age` is 300s and this leg does not use it.

    python probe_growth.py <shard_root>
"""

import argparse
import asyncio
import os

from slatedb.uniffi import (
    DbBuilder,
    DefaultMetricsRecorder,
    FlushOptions,
    FlushType,
    ObjectStore,
    PutOptions,
    Settings,
    Ttl,
    WriteOptions,
)

NON_DURABLE = WriteOptions(await_durable=False)
NO_TTL = PutOptions(ttl=Ttl.NO_EXPIRY())


def delete_requests(rec):
    total = 0
    for m in rec.snapshot():
        if not m.name.endswith("object_store.request_count"):
            continue
        if not any(l.key == "op" and "delete" in l.value.lower() for l in m.labels):
            continue
        v = m.value
        if v.is_COUNTER():
            total += v[0]
    return total


def du_bytes(path):
    total = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            total += os.path.getsize(os.path.join(root, f))
    return total


async def growth_curve(shard_root):
    store = ObjectStore.resolve("file:///")
    db_path = shard_root + "/growth"
    db = await DbBuilder(db_path, store).build()

    print("-- growth curve: bytes on disk vs. records ingested --", flush=True)
    batch = 2000
    total_records = 0
    for _ in range(5):
        for i in range(batch):
            await db.put_with_options(
                ("rec-%d" % (total_records + i)).encode(), (b"x" * 200), NO_TTL, NON_DURABLE,
            )
        total_records += batch
        await db.flush_with_options(FlushOptions(flush_type=FlushType.MEM_TABLE))
        size = du_bytes(db_path)
        print("records=%d bytes=%d bytes_per_record=%.1f" % (total_records, size, size / total_records), flush=True)

    await db.shutdown()


async def parent_reclaim(shard_root):
    store = ObjectStore.resolve("file:///")
    db_path = shard_root + "/reclaim"

    settings = Settings.default()
    # Tightened well below the 300s/60s defaults so reclaim is observable in a test run,
    # not because this is the recommended production setting.
    settings.set("l0_sst_size_bytes", "4096")
    settings.set("compactor_options.poll_interval", '"200ms"')
    settings.set("garbage_collector_options.compacted_options.interval", '"1s"')
    settings.set("garbage_collector_options.compacted_options.min_age", '"1s"')
    settings.set("garbage_collector_options.manifest_options.interval", '"1s"')
    settings.set("garbage_collector_options.manifest_options.min_age", '"1s"')

    rec = DefaultMetricsRecorder()
    builder = DbBuilder(db_path, store)
    builder.with_settings(settings)
    builder.with_metrics_recorder(rec)
    db = await builder.build()

    print("\n-- parent-version reclaim: overwrite one key, force compaction+GC --", flush=True)
    deletes_at_start = delete_requests(rec)
    key = b"parent-late-match"
    for version in range(20):
        await db.put(key, ("v%d" % version).encode() * 200)
        await db.flush_with_options(FlushOptions(flush_type=FlushType.MEM_TABLE))
    size_before_compaction = du_bytes(db_path)
    deletes_before = delete_requests(rec)
    print(
        "after 20 overwrites, before filler writes: bytes=%d deletes_since_start=%d"
        % (size_before_compaction, deletes_before - deletes_at_start), flush=True,
    )

    # Directory size alone can't isolate reclaim: triggering compaction needs enough
    # distinct L0 SSTs, and those filler writes add bytes that swamp anything reclaimed
    # from the 20 stale parent versions. Count actual object-store DELETE requests
    # instead -- that isolates "did compaction/GC remove files" from "did new data grow
    # the directory," which raw `du` cannot.
    for i in range(12):
        for j in range(50):
            await db.put_with_options(("filler-%d-%d" % (i, j)).encode(), b"x", NO_TTL, NON_DURABLE)
        await db.flush_with_options(FlushOptions(flush_type=FlushType.MEM_TABLE))
    await asyncio.sleep(3)
    size_after_compaction = du_bytes(db_path)
    deletes_after_compaction = delete_requests(rec)
    print(
        "after compaction: bytes=%d deletes_so_far=%d (delta=%d)"
        % (size_after_compaction, deletes_after_compaction, deletes_after_compaction - deletes_before),
        flush=True,
    )

    await asyncio.sleep(5)  # let the tightened GC pass run over the compacted output
    size_after_gc = du_bytes(db_path)
    deletes_after_gc = delete_requests(rec)
    print(
        "after GC pass: bytes=%d deletes_so_far=%d (delta=%d)"
        % (size_after_gc, deletes_after_gc, deletes_after_gc - deletes_after_compaction),
        flush=True,
    )

    final = await db.get(key)
    print("live read after reclaim still returns the latest version: %s" % (final == (b"v19" * 200)), flush=True)

    await db.shutdown()
    return deletes_after_gc - deletes_before


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shard_root")
    args = parser.parse_args()
    asyncio.run(growth_curve(args.shard_root))
    asyncio.run(parent_reclaim(args.shard_root))


if __name__ == "__main__":
    main()
