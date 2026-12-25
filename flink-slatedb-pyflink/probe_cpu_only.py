"""Phase 4 step 2a: isolate the per-record CPU slice by stubbing out every store
call in SlateDbJoin._step (a fake Db that returns immediately, no I/O, no event-loop
yield to a real coroutine scheduler beyond asyncio's own bookkeeping). What remains is
key encoding, decoding and the Python-level bookkeeping around each record -- the CPU
ceiling that no amount of `capacity` can hide (§3d, fact 17).

    python probe_cpu_only.py --num-records N
"""

import argparse
import asyncio
import time

from slatedb_join_job import (
    SIDE_CHILD,
    SIDE_PARENT,
    child_key,
    child_range,
    decode_child_record_id,
    parent_key,
)


class FakeIterator:
    def __init__(self, ids):
        self._ids = list(ids)

    async def next(self):
        if not self._ids:
            return None
        i = self._ids.pop(0)

        class KV:
            key = child_key("k0", i, i)

        return KV()


class FakeDb:
    def __init__(self):
        self._children = []

    async def put_with_options(self, key, value, put_opts, write_opts):
        if key.startswith(b"k0\x00B"):
            self._children.append(decode_child_record_id(key))

    async def get(self, key):
        return b"parent-0"

    async def scan(self, key_range):
        return FakeIterator(self._children)


async def step_no_io(db, side, join_key, record_id, event_ts, payload):
    if side == SIDE_CHILD:
        await db.put_with_options(child_key(join_key, event_ts, record_id), payload.encode(), None, None)
        parent = await db.get(parent_key(join_key))
    else:
        await db.put_with_options(parent_key(join_key), payload.encode(), None, None)
        parent = payload.encode()
    child_ids = []
    it = await db.scan(child_range(join_key))
    while (kv := await it.next()) is not None:
        child_ids.append(decode_child_record_id(kv.key))
    return parent, child_ids


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--num-records", type=int, default=2000)
    args = parser.parse_args()
    db = FakeDb()

    start = time.perf_counter()
    await step_no_io(db, SIDE_PARENT, "k0", 0, 0, "parent-0")
    for i in range(1, args.num_records):
        await step_no_io(db, SIDE_CHILD, "k0", i, i, "child-%d" % i)
    elapsed = time.perf_counter() - start

    print(
        "records=%d elapsed=%.4fs per_record=%.6fs throughput=%.0f/s"
        % (args.num_records, elapsed, elapsed / args.num_records, args.num_records / elapsed)
    )


if __name__ == "__main__":
    asyncio.run(main())
