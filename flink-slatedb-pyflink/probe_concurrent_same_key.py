"""Diagnostic only. Same as probe_keyed_bridge.py (which PASSES for one element), except
TWO elements share the same key/shard and both go through the exact memoization
FailoverJoin._db() uses: the first caller creates self.opening[shard] (a
concurrent.futures.Future from run_coroutine_threadsafe) and submits it; a second,
concurrent caller for the same shard just does .result() on the SAME already-submitted
future rather than submitting its own. This is the one remaining untested scenario: TWO
ambient-side callers blocked on .result() for the SAME shared future at the same time.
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


class ConcurrentSameKeyProbe(AsyncFunction):
    def open(self, runtime_context):
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()
        print("DEBUG open: dedicated loop thread started", flush=True)

        async def _resolve():
            return ObjectStore.resolve("file:///")
        fut = asyncio.run_coroutine_threadsafe(_resolve(), self.loop)
        self.store = fut.result(timeout=25)
        self.opening = {}
        self.dbs = {}
        self.path = tempfile.mkdtemp(prefix="probe-concurrent-")
        print("DEBUG open: store resolved, path=", self.path, flush=True)

    def close(self):
        self.loop.call_soon_threadsafe(self.loop.stop)
        shutil.rmtree(self.path, ignore_errors=True)

    async def _db(self):
        if "shard0" not in self.dbs:
            if "shard0" not in self.opening:
                async def _open():
                    print("DEBUG _open: entered on dedicated loop", flush=True)
                    await asyncio.sleep(3)  # force real overlap: element 1 must arrive mid-open
                    r = await DbBuilder(self.path, self.store).build()
                    print("DEBUG _open: DbBuilder.build() returned", flush=True)
                    return r
                print("DEBUG _db: submitting _open() (first caller)", flush=True)
                self.opening["shard0"] = asyncio.run_coroutine_threadsafe(_open(), self.loop)
            else:
                print("DEBUG _db: reusing already-submitted future (second caller)", flush=True)
            print("DEBUG _db: blocking on opening future", flush=True)
            self.dbs["shard0"] = self.opening["shard0"].result(timeout=25)
            print("DEBUG _db: opening future resolved", flush=True)
        return self.dbs["shard0"]

    async def async_invoke(self, keyed_row):
        n = keyed_row.f1
        print("DEBUG async_invoke enter", n, "key=", keyed_row.f0, flush=True)
        db = await self._db()
        print("DEBUG async_invoke: got db", n, flush=True)

        key = ("k%d" % n).encode()

        async def _rest():
            await db.put_with_options(
                key, b"v", PutOptions(ttl=Ttl.NO_EXPIRY()), WriteOptions(await_durable=True)
            )
            return await db.get(key)

        fut2 = asyncio.run_coroutine_threadsafe(_rest(), self.loop)
        val = fut2.result(timeout=25)
        print("DEBUG async_invoke: got put/get result", n, val, flush=True)
        return [val]


def main():
    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)

    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)

    source = env.from_source(
        NumberSequenceSource(0, 1), WatermarkStrategy.no_watermarks(), "two-elems"
    )
    keyed = source.key_by(lambda n: 0, key_type=Types.INT())
    joined = AsyncDataStream.unordered_wait(keyed, ConcurrentSameKeyProbe(), Time.milliseconds(30000), 10)
    joined.map(lambda v: v, output_type=Types.PICKLED_BYTE_ARRAY())

    env.execute("probe_concurrent_same_key")
    print("RESULT: PASS -- two concurrent same-shard callers both completed", flush=True)


if __name__ == "__main__":
    main()
