"""Diagnostic only. Same as probe_union_bridge.py (PASSES), except the DbBuilder path is
a RELATIVE path string built the same way FailoverJoin._path() builds it
(shard_root.lstrip("/") + "/shard-N", from a relative shard_root CLI arg), instead of an
absolute tempfile.mkdtemp() path every other probe so far has used. Run from this same
directory so CWD matches failover_join_job.py's invocation exactly.
"""

import asyncio
import shutil
import sys
import tempfile
import threading

from pyflink.common import Configuration
from pyflink.common.time import Time
from pyflink.common.typeinfo import Types
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import AsyncDataStream, StreamExecutionEnvironment
from pyflink.datastream.connectors.number_seq import NumberSequenceSource
from pyflink.datastream.functions import AsyncFunction

from slatedb.uniffi import DbBuilder, ObjectStore, PutOptions, Ttl, WriteOptions


class UnionBridgedProbe(AsyncFunction):
    def open(self, runtime_context):
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()

        async def _resolve():
            return ObjectStore.resolve("file:///")
        fut = asyncio.run_coroutine_threadsafe(_resolve(), self.loop)
        self.store = fut.result(timeout=25)
        self.opening = {}
        self.dbs = {}
        self.path = "run-data/phase2-relpath-probe/shards".lstrip("/") + "/shard-0"
        print("DEBUG open: ready, path=", self.path, flush=True)

    def close(self):
        self.loop.call_soon_threadsafe(self.loop.stop)

    async def _db(self):
        if "shard0" not in self.dbs:
            if "shard0" not in self.opening:
                async def _open():
                    import os
                    print("DEBUG _open: entered on dedicated loop, cwd=", os.getcwd(), flush=True)
                    r = await DbBuilder(self.path, self.store).build()
                    print("DEBUG _open: DbBuilder.build() returned", flush=True)
                    return r
                print("DEBUG _db: submitting _open() (first caller)", flush=True)
                self.opening["shard0"] = asyncio.run_coroutine_threadsafe(_open(), self.loop)
            print("DEBUG _db: blocking on opening future", flush=True)
            self.dbs["shard0"] = self.opening["shard0"].result(timeout=25)
            print("DEBUG _db: opening future resolved", flush=True)
        return self.dbs["shard0"]

    async def async_invoke(self, keyed_row):
        side, n = keyed_row.f1
        print("DEBUG async_invoke enter", side, n, "key=", keyed_row.f0, flush=True)
        db = await self._db()
        print("DEBUG async_invoke: got db", side, n, flush=True)

        key = ("%s%d" % (side, n)).encode()

        async def _rest():
            await db.put_with_options(
                key, b"v", PutOptions(ttl=Ttl.NO_EXPIRY()), WriteOptions(await_durable=True)
            )
            return await db.get(key)

        fut2 = asyncio.run_coroutine_threadsafe(_rest(), self.loop)
        val = fut2.result(timeout=25)
        print("DEBUG async_invoke: got put/get result", side, n, val, flush=True)
        return [val]


def main():
    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)

    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)

    parent_src = env.from_source(
        NumberSequenceSource(0, 0), WatermarkStrategy.no_watermarks(), "seq-parent"
    ).map(lambda n: ("A", n), output_type=Types.PICKLED_BYTE_ARRAY())
    child_src = env.from_source(
        NumberSequenceSource(0, 0), WatermarkStrategy.no_watermarks(), "seq-child"
    ).map(lambda n: ("B", n), output_type=Types.PICKLED_BYTE_ARRAY())
    source = parent_src.union(child_src)

    keyed = source.key_by(lambda row: 0, key_type=Types.INT())
    joined = AsyncDataStream.unordered_wait(keyed, UnionBridgedProbe(), Time.milliseconds(30000), 10)
    joined.map(lambda v: v, output_type=Types.PICKLED_BYTE_ARRAY())

    env.execute("probe_union_bridge")
    print("RESULT: PASS -- unioned-source keyed dedicated-loop bridge completed", flush=True)


if __name__ == "__main__":
    main()
