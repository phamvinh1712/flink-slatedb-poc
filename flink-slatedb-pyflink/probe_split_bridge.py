"""Diagnostic only. Isolates one remaining structural difference between
probe_async_bridge.py (works) and FailoverJoin (hangs at DbBuilder(...).build()
even on a dedicated, persistently-running loop): the working probe resolves the
ObjectStore AND calls DbBuilder(...).build() inside ONE coroutine, submitted ONCE
via run_coroutine_threadsafe. FailoverJoin does them as TWO SEPARATE
run_coroutine_threadsafe submissions at different times -- store resolved once in
open(), db opened later in _db(). No Flink/Beam involved at all here: pure asyncio
+ threading + the dedicated loop pattern, to see if the two-submission split alone
reproduces the hang.
"""

import asyncio
import shutil
import tempfile
import threading
import time

from slatedb.uniffi import DbBuilder, ObjectStore


def main():
    loop = asyncio.new_event_loop()
    thread = threading.Thread(target=loop.run_forever, daemon=True)
    thread.start()
    print("dedicated loop thread started", flush=True)

    async def _resolve():
        return ObjectStore.resolve("file:///")

    fut1 = asyncio.run_coroutine_threadsafe(_resolve(), loop)
    store = fut1.result(timeout=25)
    print("store resolved (submission #1, completed):", store, flush=True)

    time.sleep(1)  # let the dedicated loop sit idle for a bit, like open()->first _step()

    path = tempfile.mkdtemp(prefix="probe-split-")
    print("path:", path, flush=True)

    async def _open():
        print("  _open: entered on dedicated loop, calling DbBuilder.build()", flush=True)
        r = await DbBuilder(path, store).build()
        print("  _open: DbBuilder.build() returned", flush=True)
        return r

    print("submitting _open() (submission #2, separate from #1)", flush=True)
    fut2 = asyncio.run_coroutine_threadsafe(_open(), loop)
    db = fut2.result(timeout=25)
    print("RESULT: PASS -- db opened via a second, separate dedicated-loop submission:", db, flush=True)

    shutil.rmtree(path, ignore_errors=True)
    loop.call_soon_threadsafe(loop.stop)


if __name__ == "__main__":
    main()
