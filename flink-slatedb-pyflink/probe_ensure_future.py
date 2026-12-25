"""Diagnostic only, no SlateDB at all. SlateDbJoin.async_invoke (inherited unchanged by
FailoverJoin) does:

    task = asyncio.ensure_future(self._chained_step(...))
    self.pending[join_key] = task
    return await task

-- wrapping the whole per-element step chain in a Task via ensure_future() before
awaiting it, so a concurrent same-key arrival can chain onto the SAME pending Task.
Neither probe_async_bridge.py nor probe_split_bridge_flink.py (both passing) replicate
this: their async_invoke bodies await things directly, never via ensure_future(). This
isolates whether a Task created by plain asyncio.ensure_future() inside async_invoke's
own body ever actually gets scheduled/stepped by this harness's ambient loop -- pure
asyncio.sleep(), no SlateDB, no bridging.
"""

import asyncio
import sys

from pyflink.common import Configuration
from pyflink.common.time import Time
from pyflink.common.typeinfo import Types
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import AsyncDataStream, StreamExecutionEnvironment
from pyflink.datastream.connectors.number_seq import NumberSequenceSource
from pyflink.datastream.functions import AsyncFunction


class EnsureFutureProbe(AsyncFunction):
    async def _inner(self, n):
        print("DEBUG _inner enter", n, flush=True)
        await asyncio.sleep(0.1)
        print("DEBUG _inner after sleep", n, flush=True)
        return n * 2

    async def async_invoke(self, n):
        print("DEBUG async_invoke enter", n, flush=True)
        task = asyncio.ensure_future(self._inner(n))
        print("DEBUG async_invoke: ensure_future created task, awaiting it", n, flush=True)
        val = await task
        print("DEBUG async_invoke: task completed", n, val, flush=True)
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
    joined = AsyncDataStream.unordered_wait(source, EnsureFutureProbe(), Time.milliseconds(20000), 10)
    joined.map(lambda v: v, output_type=Types.PICKLED_BYTE_ARRAY())

    env.execute("probe_ensure_future")
    print("RESULT: PASS -- ensure_future-created Task completed inside the Flink/Beam worker")


if __name__ == "__main__":
    main()
