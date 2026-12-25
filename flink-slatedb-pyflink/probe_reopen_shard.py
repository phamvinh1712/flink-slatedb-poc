"""Throwaway diagnostic, not a deliverable. Tests whether re-opening (via a fresh,
standalone asyncio.run(), no Flink/Beam at all) a shard DB previously written by
failover_join_job.py's FailoverJoin (which uses an absolute path + a dedicated
event-loop bridge) hangs or fails, one shard at a time, with a short bounded timeout.
"""
import asyncio
import sys
from slatedb.uniffi import DbBuilder, ObjectStore

shard_root = sys.argv[1]
shard = int(sys.argv[2])
path = shard_root.lstrip("/") + "/shard-%d" % shard

async def go():
    store = ObjectStore.resolve("file:///")
    print("opening", path, flush=True)
    db = await DbBuilder(path, store).build()
    print("opened OK", flush=True)
    await db.shutdown()
    print("shutdown OK", flush=True)

asyncio.run(asyncio.wait_for(go(), timeout=90))
