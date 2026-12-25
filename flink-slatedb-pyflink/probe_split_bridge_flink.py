"""Diagnostic only. Same minimal AsyncFunction shape as probe_async_bridge.py (which
PASSES), except ObjectStore.resolve() happens in open() -- a SEPARATE
run_coroutine_threadsafe submission, resolved and done before async_invoke ever runs
-- instead of inside the same coroutine that opens the db. This is the one remaining
structural difference from FailoverJoin that probe_split_bridge.py (no Flink at all)
just showed does NOT reproduce the hang by itself. If this hangs, the bug needs BOTH
the split-submission shape AND the Flink/Beam worker harness together.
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


class SplitBridgedProbe(AsyncFunction):
    def open(self, runtime_context):
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()
        print("DEBUG open: dedicated loop thread started", flush=True)

        async def _resolve():
            return ObjectStore.resolve("file:///")
        fut = asyncio.run_coroutine_threadsafe(_resolve(), self.loop)
        self.store = fut.result(timeout=25)
        print("DEBUG open: store resolved via its OWN submission", flush=True)

    def close(self):
        self.loop.call_soon_threadsafe(self.loop.stop)

    async def _open_db(self, path):
        print("DEBUG _open_db: entered on dedicated loop", flush=True)
        db = await DbBuilder(path, self.store).build()
        print("DEBUG _open_db: DbBuilder.build() returned", flush=True)
        return db

    async def async_invoke(self, n):
        print("DEBUG async_invoke enter", n, flush=True)
        path = tempfile.mkdtemp(prefix="probe-splitflink-")
        fut = asyncio.run_coroutine_threadsafe(self._open_db(path), self.loop)
        print("DEBUG submitted _open_db to dedicated loop, blocking for result", flush=True)
        db = fut.result(timeout=25)
        print("DEBUG got db from dedicated loop:", db, flush=True)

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
    joined = AsyncDataStream.unordered_wait(source, SplitBridgedProbe(), Time.milliseconds(30000), 10)
    joined.map(lambda v: v, output_type=Types.PICKLED_BYTE_ARRAY())

    env.execute("probe_split_bridge_flink")
    print("RESULT: PASS -- split-submission dedicated-loop bridge completed inside the Flink/Beam worker")


if __name__ == "__main__":
    main()
