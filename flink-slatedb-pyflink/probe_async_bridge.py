"""Diagnostic only, not a Phase 2 deliverable: isolates whether SlateDB's uniffi async
bridge can complete when driven by a DEDICATED, persistently-running event loop on its
own background thread (created once in open(), never swapped), submitted to from
async_invoke via run_coroutine_threadsafe + blocking .result(), instead of relying on
whatever loop PyFlink/Beam's process-mode AsyncFunction operator runs async_invoke
coroutines on itself.

Minimal on purpose: one element, one AsyncFunction, one db open + put + get. If this
hangs the same way slatedb_join_job.py does, the dedicated-loop theory is wrong and the
issue is deeper than event-loop identity. If it completes, the theory holds and the
pattern is a viable Phase 2 workaround.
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


class BridgedProbe(AsyncFunction):
    def open(self, runtime_context):
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()
        print("DEBUG open: dedicated loop thread started", flush=True)

    def close(self):
        self.loop.call_soon_threadsafe(self.loop.stop)

    async def _work(self, path):
        store = ObjectStore.resolve("file:///")
        db = await DbBuilder(path, store).build()
        await db.put_with_options(
            b"k", b"v", PutOptions(ttl=Ttl.NO_EXPIRY()), WriteOptions(await_durable=True)
        )
        val = await db.get(b"k")
        await db.shutdown()
        return val

    async def async_invoke(self, n):
        print("DEBUG async_invoke enter", n, flush=True)
        path = tempfile.mkdtemp(prefix="probe-bridge-")
        fut = asyncio.run_coroutine_threadsafe(self._work(path), self.loop)
        print("DEBUG submitted to dedicated loop, blocking for result", flush=True)
        val = fut.result(timeout=20)
        print("DEBUG got result from dedicated loop:", val, flush=True)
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
    joined = AsyncDataStream.unordered_wait(source, BridgedProbe(), Time.milliseconds(30000), 10)
    joined.map(lambda v: v, output_type=Types.PICKLED_BYTE_ARRAY())

    env.execute("probe_async_bridge")
    print("RESULT: PASS -- dedicated-loop bridge completed inside the Flink/Beam worker")


if __name__ == "__main__":
    main()
