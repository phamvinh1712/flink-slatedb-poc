"""Phase 0 steps 4-5: confirm AsyncFunction runs in this venv, using the same
NumberSequenceSource Phase 1 needs, and pin down what a checkpoint barrier does to
in-flight async_invoke calls: drain (wait for them) or persist-and-replay (snapshot the
pending queue and resubmit after restore).

Code reading already answers this (see README.md): `AsyncOperation.finish()` in
`fn_execution/datastream/process/async_function/operation.py` calls
`_wait_for_in_flight_inputs_finished()`, which loops on
`queue.wait_for_in_flight_elements_processed()` until the queue is empty, and fact 11
established that `prepareSnapshotPreBarrier` calls `invokeFinishBundle()` (-> `finish()`)
before a checkpoint barrier proceeds. So it drains. This script confirms it empirically:
one record sleeps SLEEP_SECONDS inside async_invoke; if checkpoints drain, no checkpoint
can complete while that record is in flight, and the completed-checkpoint timestamps
recorded by polling the REST API must all fall outside the sleep window.

    JAVA_HOME=<temurin17> python hello_async.py
"""

import json
import os
import sys
import tempfile
import time
import urllib.request

from pyflink.common import Configuration
from pyflink.common.time import Time
from pyflink.common.typeinfo import Types
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import AsyncDataStream, StreamExecutionEnvironment
from pyflink.datastream.connectors.number_seq import NumberSequenceSource
from pyflink.datastream.functions import AsyncFunction

SLEEP_SECONDS = 4
TAIL_COUNT = 15
TAIL_SLEEP = 0.3
REST_PORT = 8091
TIMESTAMP_FILE = os.path.join(tempfile.gettempdir(), "hello_async_sleep_window.json")


class SlowOnFirst(AsyncFunction):
    """Capacity is pinned to 1 (see main()), so this runs fully serially: element 0
    occupies the only in-flight slot for SLEEP_SECONDS, then each tail element holds it
    for TAIL_SLEEP. That keeps the job alive well past the sleep window so periodic
    checkpoints have room to complete outside it, not just get stuck racing shutdown."""

    async def async_invoke(self, value):
        import asyncio

        if value == 0:
            start = time.time()
            await asyncio.sleep(SLEEP_SECONDS)
            end = time.time()
            with open(TIMESTAMP_FILE, "w") as f:
                json.dump({"start": start, "end": end}, f)
        else:
            await asyncio.sleep(TAIL_SLEEP)
        return [value * 2]


def poll_checkpoints(job_id, deadline):
    """Record (poll_time, checkpoint_id, trigger_ts, ack_ts) for every completed
    checkpoint seen in the 'history' list, deduped by checkpoint id, until deadline."""
    url = "http://localhost:%d/jobs/%s/checkpoints" % (REST_PORT, job_id)
    seen = {}
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1) as resp:
                data = json.load(resp)
            for entry in data.get("history", []):
                if entry.get("status") == "COMPLETED":
                    seen[entry["id"]] = (
                        entry.get("trigger_timestamp"),
                        entry.get("latest_ack_timestamp"),
                    )
        except Exception:
            pass
        time.sleep(0.2)
    return seen


def main():
    if os.path.exists(TIMESTAMP_FILE):
        os.remove(TIMESTAMP_FILE)

    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    config.set_string("rest.port", str(REST_PORT))
    config.set_string("execution.checkpointing.checkpoints-after-tasks-finish.enabled", "true")
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(1)
    env.enable_checkpointing(300)

    source = env.from_source(
        NumberSequenceSource(0, TAIL_COUNT), WatermarkStrategy.no_watermarks(), "seq"
    )
    result = AsyncDataStream.unordered_wait(source, SlowOnFirst(), Time.seconds(120), 1)
    result.map(lambda v: v, output_type=Types.LONG())

    job_client = env.execute_async("hello_async_checkpoint_drain")
    job_id = str(job_client.get_job_id())
    print("job id", job_id)

    deadline = time.time() + SLEEP_SECONDS + TAIL_COUNT * TAIL_SLEEP + 15
    samples = poll_checkpoints(job_id, deadline)

    while True:
        try:
            status = str(job_client.get_job_status().result())
        except Exception:
            # MiniCluster already shut down: the job finished between our last
            # poll and this call.
            print("job status: FINISHED (MiniCluster shut down)")
            break
        if "FINISHED" in status or "FAILED" in status or "CANCELED" in status:
            print("job status:", status)
            break
        time.sleep(0.3)

    if not os.path.exists(TIMESTAMP_FILE):
        print("RESULT: INCONCLUSIVE - sleep window file never written")
        sys.exit(1)

    with open(TIMESTAMP_FILE) as f:
        window = json.load(f)
    sleep_start, sleep_end = window["start"], window["end"]
    print("sleep window: %.3f -> %.3f (%.1fs)" % (sleep_start, sleep_end, sleep_end - sleep_start))

    print("checkpoints observed:", len(samples))
    completed_during_sleep = []
    for cp_id, (trigger_ts, ack_ts) in sorted(samples.items()):
        trigger_s = trigger_ts / 1000.0 if trigger_ts is not None else None
        ack_s = ack_ts / 1000.0 if ack_ts is not None else None
        inside = ack_s is not None and sleep_start < ack_s < sleep_end
        print("  cp %s: trigger=%.3f ack=%.3f (%.3fs after sleep_start) inside_sleep=%s"
              % (cp_id, trigger_s, ack_s, ack_s - sleep_start, inside))
        if inside:
            completed_during_sleep.append(cp_id)

    if not samples:
        print("RESULT: INCONCLUSIVE - no completed checkpoint observed at all")
    elif completed_during_sleep:
        print("RESULT: PERSIST-AND-REPLAY - a checkpoint completed while async_invoke was still sleeping")
    else:
        print("RESULT: DRAIN - no checkpoint completed while async_invoke was still sleeping")


if __name__ == "__main__":
    main()
