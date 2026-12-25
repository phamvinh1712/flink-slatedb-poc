"""Diagnostic only. Same dedicated-loop SlateDB bridge as probe_split_bridge_flink.py
(which PASSES), except the source is keyed (key_by) before AsyncDataStream.unordered_wait,
matching FailoverJoin's real usage exactly: async_invoke receives a Row(f0=key, f1=value)
and must unwrap .f1. This is the last untested structural difference between the passing
probes and the hanging real job.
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


class KeyedBridgedProbe(AsyncFunction):
    def open(self, runtime_context):
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()
        print("DEBUG open: dedicated loop thread started", flush=True)

        async def _resolve():
            return ObjectStore.resolve("file:///")
        fut = asyncio.run_coroutine_threadsafe(_resolve(), self.loop)
        self.store = fut.result(timeout=25)
        print("DEBUG open: store resolved", flush=True)

    def close(self):
        self.loop.call_soon_threadsafe(self.loop.stop)

    async def _open_db(self, path):
        print("DEBUG _open_db: entered on dedicated loop", flush=True)
        db = await DbBuilder(path, self.store).build()
        print("DEBUG _open_db: DbBuilder.build() returned", flush=True)
        return db

    async def async_invoke(self, keyed_row):
        n = keyed_row.f1
        print("DEBUG async_invoke enter", n, "key=", keyed_row.f0, flush=True)
        path = tempfile.mkdtemp(prefix="probe-keyed-")
        fut = asyncio.run_coroutine_threadsafe(self._open_db(path), self.loop)
        print("DEBUG submitted _open_db, blocking for result", flush=True)
        db = fut.result(timeout=25)
        print("DEBUG got db:", db, flush=True)

        async def _rest():
            await db.put_with_options(
                b"k", b"v", PutOptions(ttl=Ttl.NO_EXPIRY()), WriteOptions(await_durable=True)
            )
            val = await db.get(b"k")
            await db.shutdown()
            return val

        fut2 = asyncio.run_coroutine_threadsafe(_rest(), self.loop)
        val = fut2.result(timeout=25)
        print("DEBUG got put/get/shutdown result:", val, flush=True)
        shutil.rmtree(path, ignore_errors=True)
        return [val]


def main():
    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)

    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)

    source = env.from_source(
        NumberSequenceSource(0, 0), WatermarkStrategy.no_watermarks(), "one-elem"
    )
    keyed = source.key_by(lambda n: 0, key_type=Types.INT())
    joined = AsyncDataStream.unordered_wait(keyed, KeyedBridgedProbe(), Time.milliseconds(30000), 10)
    joined.map(lambda v: v, output_type=Types.PICKLED_BYTE_ARRAY())

    env.execute("probe_keyed_bridge")
    print("RESULT: PASS -- keyed dedicated-loop bridge completed inside the Flink/Beam worker")


if __name__ == "__main__":
    main()
