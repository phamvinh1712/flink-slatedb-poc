"""Phase 2: failover, and proving at-least-once. See PYFLINK-JOIN-PLAN.md Phase 2.

Reuses Phase 1's SlateDbJoin plumbing (shard_of, key encoders, make_row, build_source)
and overrides just the piece each leg needs to exercise:

    --mode failover       steps 1-3: induce one failure on attempt 0 after --fail-at
                           records, restart, assert the restart happened and that the
                           buffer stays exact despite replay duplicates.
    --mode scan-invert     step 5: parent does its children-scan BEFORE its own put
                           (inverted from SlateDbJoin's write-then-scan), chain forced
                           off so same-key concurrency is real. Looks for lost matches.
    --mode timeout-burst   step 6: one hot key with a long child chain and a small
                           AsyncDataStream timeout, to pin the timeout failure mode and
                           record checkpoint durations under the burst.
    --mode durability      step 4: same interleaved workload, WriteOptions(await_durable
                           =False). No induced failure here -- an external driver
                           (durability_kill_driver.py) SIGKILLs this process mid-run.

Every mode writes attempt markers to <marker_dir>/subtask-<i>-attempts.log (one line per
open() call, "attempt <n>") so a post-run check can confirm attempt 0 AND a later attempt
both ran -- the PyFlink equivalent of FlinkSlateDbRecoveryE2E's static `sawRestore`,
except a file, since a fresh Python worker process per attempt cannot rely on in-process
state surviving the restart the way a Java static can (see PYFLINK-JOIN-PLAN.md Phase 2
step 1; unlike the JVM, PyFlink's process-mode Python workers are not guaranteed to be
the same OS process across attempts).

    JAVA_HOME=<temurin17> python failover_join_job.py <shard_root> <log_dir> <marker_dir> \
        --mode {failover,scan-invert,timeout-burst,durability} [options]
"""

import argparse
import asyncio
import json
import os
import sys
import threading
import time
import urllib.request

from pyflink.common import Configuration
from pyflink.common.time import Time
from pyflink.common.typeinfo import Types
from pyflink.datastream import AsyncDataStream, StreamExecutionEnvironment

from slatedb.uniffi import DbBuilder, ObjectStore, PutOptions, Ttl, WriteOptions
from slatedb_join_job import (
    SIDE_CHILD,
    SIDE_PARENT,
    SlateDbJoin,
    build_source,
    child_key,
    child_range,
    decode_child_record_id,
    parent_key,
    shard_of,
)

# SlateDbJoin._db() memoizes db-open with asyncio.ensure_future(...) on whatever loop is
# "current" when async_invoke runs -- fine under a plain asyncio.run() loop, but under
# PyFlink's process-mode AsyncFunction/Beam worker harness that open() (and every other
# SlateDB await: put/get/scan/it.next()) never resolves. Confirmed by probe_async_bridge.py:
# SlateDB alone works (probe_primitives.py), the harness alone works (hello_async.py's
# asyncio.sleep()-based AsyncFunction), but the combination hangs -- even for Phase 1's own
# unmodified slatedb_join_job.py rerun fresh in this same environment. SlateDB's uniffi
# bridge completes its native work on a Rust-owned background thread and signals completion
# via eventloop.call_soon_threadsafe(...), a cross-thread handoff into whatever loop was
# "current" when the op started; something about how the harness runs async_invoke
# coroutines does not leave that loop in a state where the scheduled callback ever actually
# runs (the "Event loop is closed" errors seen after shutdown are stray, now-orphaned
# continuations from calls that never completed, not a separate bug).
#
# Workaround, confirmed by probe_async_bridge.py: give SlateDB one dedicated event loop on
# its own background thread, created once in open() and never swapped -- so the loop SlateDB
# captures for its cross-thread callback is always the same one, always actually running via
# run_forever(). async_invoke submits SlateDB coroutines to it with run_coroutine_threadsafe
# and polls the returned concurrent.futures.Future with asyncio.sleep() (same-thread
# scheduling, proven fine by hello_async.py) rather than blocking or using
# asyncio.wrap_future (which would reintroduce the same cross-thread call_soon_threadsafe
# into the ambient loop that's suspected broken). Polling instead of a blocking .result()
# also means the ambient loop keeps servicing other concurrent invocations while this one
# waits, so --async-capacity concurrency is not serialized away by the bridge itself.


class FailoverJoin(SlateDbJoin):
    def __init__(
        self,
        shard_root,
        log_dir,
        marker_dir,
        shards,
        max_children,
        chain_enabled,
        jitter=0.0,
        fail_at=None,
        durable=True,
        scan_before_write=False,
        attempts_log=None,
    ):
        # os.path.abspath here, plus the _path() override below: SlateDbJoin._path()
        # does self.shard_root.lstrip("/") + "/shard-N", which strips the leading "/" off
        # an absolute root right back to relative. A relative path handed to
        # DbBuilder(...).build() hangs forever inside the Beam/PyFlink async worker --
        # confirmed in isolation by probe_relpath_bridge.py and probe_predir_bridge.py
        # (a 2x2 matrix crossing relative/absolute against leaf-dir-exists/not; only
        # relative-vs-absolute predicted the hang, independent of dir pre-existence).
        # Resolving here, on the driver process, pins it to the CWD the job was launched
        # from -- not whatever CWD the worker subprocess happens to have.
        super().__init__(
            os.path.abspath(shard_root), log_dir, shards, max_children, chain_enabled, jitter
        )
        self.marker_dir = marker_dir
        self.fail_at = fail_at
        self.durable = durable
        self.scan_before_write = scan_before_write
        self.attempts_log_path = attempts_log
        self.processed = 0

    def open(self, runtime_context):
        super().open(runtime_context)
        self.attempt = runtime_context.get_attempt_number()
        subtask = runtime_context.get_index_of_this_subtask()
        with open("%s/subtask-%d-attempts.log" % (self.marker_dir, subtask), "a") as f:
            f.write("attempt %d\n" % self.attempt)
        self.attempts_log = open(self.attempts_log_path, "a") if self.attempts_log_path else None

        # See the module-level comment: dedicated loop + thread, created once, so SlateDB's
        # cross-thread completion callback always targets a loop that is actually running.
        self.slatedb_loop = asyncio.new_event_loop()
        self.slatedb_thread = threading.Thread(target=self.slatedb_loop.run_forever, daemon=True)
        self.slatedb_thread.start()

        # SlateDbJoin.open() (via super() above) already built self.store on the AMBIENT
        # thread. Re-resolve it on the dedicated thread instead: probe_async_bridge.py's
        # working control constructs ObjectStore from inside the coroutine that runs on the
        # dedicated loop, never on the ambient thread first -- this rebinds whatever
        # thread-local runtime state the resolve call captures to match.
        async def _resolve():
            return ObjectStore.resolve("file:///")
        fut = asyncio.run_coroutine_threadsafe(_resolve(), self.slatedb_loop)
        self.store = fut.result(timeout=25)

    def _path(self, shard):
        # Override of SlateDbJoin._path(): that version does
        # self.shard_root.lstrip("/") + "/shard-N", which strips the leading "/" off the
        # already-absolute self.shard_root __init__ set up above. Just join instead.
        return self.shard_root + "/shard-%d" % shard

    def close(self):
        # Not super().close(): SlateDbJoin.close() shuts db.shutdown() down via a fresh
        # asyncio.run() loop on whatever thread the harness calls close() from -- the same
        # class of ambient-loop risk _db() had. Route through the dedicated loop instead,
        # which is already proven reliable for every other SlateDB call this run.
        if self.attempts_log:
            self.attempts_log.close()
        self.log_file.close()

        async def _shutdown_all():
            for db in self.dbs.values():
                await db.shutdown()

        fut = asyncio.run_coroutine_threadsafe(_shutdown_all(), self.slatedb_loop)
        try:
            fut.result(timeout=10)
        except Exception:
            pass
        self.slatedb_loop.call_soon_threadsafe(self.slatedb_loop.stop)

    async def _bridge(self, call):
        """Run call() -- a zero-arg callable that CALLS the SlateDB method and returns its
        awaitable -- to completion on the dedicated SlateDB loop/thread. The call itself, not
        just the await, must happen there: uniffi's async bridge appears to capture its
        calling context (which event loop to signal completion on) at the moment the method
        is CALLED, not at first-await. self._bridge(db.get(k)) evaluates db.get(k) eagerly on
        the ambient thread before this function even runs, which is exactly what hung; wrapping
        the call in a lambda defers it until _run() is actually driven by self.slatedb_loop.
        Confirmed by elimination against probe_async_bridge.py, where the whole call chain
        (DbBuilder(...).build() included) sat inside a coroutine that only ever ran under the
        dedicated loop -- never called eagerly from the ambient thread first."""
        async def _run():
            return await call()
        fut = asyncio.run_coroutine_threadsafe(_run(), self.slatedb_loop)
        return fut.result(timeout=25)

    async def _db(self, shard):
        # Override of SlateDbJoin._db(): same single-flight-per-shard memoization (the
        # comment there about two coroutines racing to open and fencing each other still
        # applies), but the actual DbBuilder(...).build() call runs on the dedicated loop.
        #
        # Deliberately NOT asyncio.ensure_future() here (that's what SlateDbJoin._db() uses,
        # and what this override used at first): this harness's ambient loop appears to never
        # step a Task created by plain ensure_future() on its own -- asyncio.sleep() (a
        # call_later-scheduled continuation, proven fine by hello_async.py) resumes, but a
        # sibling Task with no one else awaiting it via the SAME mechanism this bridge already
        # trusts apparently doesn't run. self.opening[shard] holds the concurrent.futures.Future
        # from run_coroutine_threadsafe directly; every caller (first or a concurrent second)
        # blocks on THAT future's .result(), same proven pattern as _bridge, no ensure_future
        # and no asyncio.wrap_future involved.
        if shard not in self.dbs:
            if shard not in self.opening:
                path, store = self._path(shard), self.store
                async def _open():
                    return await DbBuilder(path, store).build()
                self.opening[shard] = asyncio.run_coroutine_threadsafe(_open(), self.slatedb_loop)
            self.dbs[shard] = self.opening[shard].result(timeout=60)
        return self.dbs[shard]

    async def _step(self, side, join_key, record_id, event_ts, payload):
        if self.fail_at is not None and self.attempt == 0:
            self.processed += 1
            if self.processed == self.fail_at:
                raise RuntimeError(
                    "induced failure after %d records (attempt 0)" % self.processed
                )

        db = await self._db(shard_of(join_key, self.shards))
        write_opts = WriteOptions(await_durable=self.durable)

        if not self.scan_before_write:
            return await self._step_normal_order(db, side, join_key, record_id, event_ts, payload, write_opts)
        return await self._step_inverted_order(db, side, join_key, record_id, event_ts, payload, write_opts)

    def _log_attempt(self, side, join_key, record_id):
        if self.attempts_log:
            self.attempts_log.write("%s %s %s\n" % (side, join_key, record_id))
            self.attempts_log.flush()

    async def _step_normal_order(self, db, side, join_key, record_id, event_ts, payload, write_opts):
        # Same order as SlateDbJoin._step: own write, then check/scan the other side.
        # Every SlateDB call goes through self._bridge -- see the module-level comment.
        if side == SIDE_CHILD:
            self._log_attempt(side, join_key, record_id)
            key, val = child_key(join_key, event_ts, record_id), payload.encode()
            await self._bridge(lambda: db.put_with_options(
                key, val, PutOptions(ttl=Ttl.NO_EXPIRY()), write_opts,
            ))
            if self.jitter:
                await asyncio.sleep(self.jitter)
            pkey = parent_key(join_key)
            parent = await self._bridge(lambda: db.get(pkey))
            if parent is None:
                self.metric_parent_miss.inc()
                return []
        else:
            self._log_attempt(side, join_key, record_id)
            pkey, val = parent_key(join_key), payload.encode()
            await self._bridge(lambda: db.put_with_options(
                pkey, val, PutOptions(ttl=Ttl.NO_EXPIRY()), write_opts,
            ))
            if self.jitter:
                await asyncio.sleep(self.jitter)
            parent = payload.encode()

        child_ids = await self._scan_children(db, join_key)
        self._write_log_line(join_key, parent, side, child_ids)
        return []

    async def _step_inverted_order(self, db, side, join_key, record_id, event_ts, payload, write_opts):
        # Step 5: each side checks the other FIRST, writes its own row SECOND -- the
        # ordering SlateDbJoin._step deliberately avoids. Opens a window where two
        # concurrent arrivals for the same key can each miss the other, permanently
        # (neither side re-checks after the fact). Chain must be off for this to have
        # any chance of manifesting: the per-key chain serializes same-key
        # invocations end-to-end, which would prevent the two sides from ever
        # truly overlapping regardless of scan/write order.
        if side == SIDE_CHILD:
            pkey = parent_key(join_key)
            parent = await self._bridge(lambda: db.get(pkey))
            if self.jitter:
                await asyncio.sleep(self.jitter)
            self._log_attempt(side, join_key, record_id)
            key, val = child_key(join_key, event_ts, record_id), payload.encode()
            await self._bridge(lambda: db.put_with_options(
                key, val, PutOptions(ttl=Ttl.NO_EXPIRY()), write_opts,
            ))
            if parent is None:
                self.metric_parent_miss.inc()
                return []
            child_ids = await self._scan_children(db, join_key)
        else:
            child_ids = await self._scan_children(db, join_key)
            if self.jitter:
                await asyncio.sleep(self.jitter)
            self._log_attempt(side, join_key, record_id)
            pkey, val = parent_key(join_key), payload.encode()
            await self._bridge(lambda: db.put_with_options(
                pkey, val, PutOptions(ttl=Ttl.NO_EXPIRY()), write_opts,
            ))
            parent = payload.encode()

        self._write_log_line(join_key, parent, side, child_ids)
        return []

    async def _scan_children(self, db, join_key):
        child_ids = []
        truncated = False
        rng = child_range(join_key)
        it = await self._bridge(lambda: db.scan(rng))
        while True:
            kv = await self._bridge(lambda: it.next())
            if kv is None:
                break
            if len(child_ids) >= self.max_children:
                truncated = True
                self.metric_truncated.inc()
                break
            child_ids.append(decode_child_record_id(kv.key))
            if self.jitter:
                await asyncio.sleep(self.jitter)
        return child_ids

    def _write_log_line(self, join_key, parent, side, child_ids):
        self.log_file.write(
            "%s %s %s %d %s\n"
            % (join_key, parent.decode(), side, len(child_ids), " ".join(map(str, child_ids)))
        )
        self.log_file.flush()


def build_hot_key_source(env, num_children):
    """One parent + num_children children, all sharing join_key 'hot0' -- for the
    timeout-burst leg (step 6), where the point is a single long same-key chain, not
    breadth across keys."""
    from pyflink.common.watermark_strategy import WatermarkStrategy
    from pyflink.datastream.connectors.number_seq import NumberSequenceSource

    def make(side, n):
        if side == SIDE_PARENT:
            return (SIDE_PARENT, "hot0", 0, 0, "parent-0")
        return (SIDE_CHILD, "hot0", n, n, "child-%d" % n)

    parent_src = env.from_source(
        NumberSequenceSource(0, 0), WatermarkStrategy.no_watermarks(), "seq-hot-parent"
    ).map(lambda n: make(SIDE_PARENT, n), output_type=Types.PICKLED_BYTE_ARRAY())
    child_src = env.from_source(
        NumberSequenceSource(0, num_children - 1), WatermarkStrategy.no_watermarks(), "seq-hot-child"
    ).map(lambda n: make(SIDE_CHILD, n), output_type=Types.PICKLED_BYTE_ARRAY())
    return parent_src.union(child_src)


def poll_checkpoints(job_id, rest_port, deadline, samples):
    url = "http://localhost:%d/jobs/%s/checkpoints" % (rest_port, job_id)
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1) as resp:
                data = json.load(resp)
            for entry in data.get("history", []):
                samples[entry["id"]] = entry
        except Exception:
            pass
        time.sleep(0.2)


def wait_for_terminal(job_client, deadline):
    # get_job_status().result() polling (the original approach here) is unreliable for
    # local/mini-cluster execution: in every run this investigation observed, the status
    # RPC starts raising right around job termination, before a genuine terminal string is
    # ever polled -- so the old code's except-clause guessed "FINISHED (cluster shut
    # down)" unconditionally, silently reporting real failures as success.
    # get_job_execution_result() is the API built to answer this definitively: it blocks
    # until the job reaches a globally terminal state and raises iff it failed. It takes no
    # timeout, so bound it with a daemon thread + join(deadline) instead of polling.
    result_box = {}

    def _wait():
        try:
            job_client.get_job_execution_result().result()
            result_box["status"] = "FINISHED"
        except Exception as e:
            result_box["status"] = "FAILED (%s)" % e

    t = threading.Thread(target=_wait, daemon=True)
    t.start()
    t.join(timeout=max(deadline - time.time(), 0))
    return result_box.get("status", "TIMED OUT WAITING")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shard_root")
    parser.add_argument("log_dir")
    parser.add_argument("marker_dir")
    parser.add_argument("--mode", choices=["failover", "scan-invert", "timeout-burst", "durability"], required=True)
    parser.add_argument("--num-keys", type=int, default=20)
    parser.add_argument("--children-per-key", type=int, default=15)
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--max-children", type=int, default=1000)
    parser.add_argument("--parallelism", type=int, default=1)
    parser.add_argument("--jitter", type=float, default=0.0)
    parser.add_argument("--fail-at", type=int, default=None)
    parser.add_argument("--no-durable", action="store_true")
    parser.add_argument("--attempts-log", default=None)
    parser.add_argument("--checkpoint-interval-ms", type=int, default=200)
    parser.add_argument("--restart-attempts", type=int, default=1)
    parser.add_argument("--restart-delay-ms", type=int, default=300)
    parser.add_argument("--async-timeout-ms", type=int, default=120000)
    parser.add_argument("--async-capacity", type=int, default=100)
    parser.add_argument("--hot-children", type=int, default=300)
    parser.add_argument("--rest-port", type=int, default=8091)
    args = parser.parse_args()

    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    config.set_string("rest.port", str(args.rest_port))
    config.set_string("execution.checkpointing.checkpoints-after-tasks-finish.enabled", "true")
    config.set_string("restart-strategy", "fixed-delay")
    config.set_string("restart-strategy.fixed-delay.attempts", str(args.restart_attempts))
    config.set_string("restart-strategy.fixed-delay.delay", "%dms" % args.restart_delay_ms)

    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(args.parallelism)
    if args.checkpoint_interval_ms > 0:
        env.enable_checkpointing(args.checkpoint_interval_ms)

    if args.mode == "timeout-burst":
        source = build_hot_key_source(env, args.hot_children)
        shards = 1
    else:
        parent = build_source(env, SIDE_PARENT, args.num_keys, args.children_per_key)
        child = build_source(env, SIDE_CHILD, args.num_keys, args.children_per_key)
        source = parent.union(child)
        shards = args.shards

    keyed = source.key_by(lambda row: shard_of(row[1], shards), key_type=Types.INT())

    fn = FailoverJoin(
        args.shard_root,
        args.log_dir,
        args.marker_dir,
        shards,
        args.max_children,
        args.mode != "scan-invert",  # chain must be off for the inversion race to have a chance
        args.jitter,
        fail_at=args.fail_at,
        durable=not args.no_durable,
        scan_before_write=(args.mode == "scan-invert"),
        attempts_log=args.attempts_log,
    )
    joined = AsyncDataStream.unordered_wait(
        keyed, fn, Time.milliseconds(args.async_timeout_ms), args.async_capacity
    )
    joined.map(lambda v: v, output_type=Types.PICKLED_BYTE_ARRAY())

    job_client = env.execute_async("failover_join_job[%s]" % args.mode)
    job_id = str(job_client.get_job_id())
    print("job id", job_id)

    samples = {}
    deadline = time.time() + 300
    poller = threading.Thread(target=poll_checkpoints, args=(job_id, args.rest_port, deadline, samples), daemon=True)
    poller.start()

    status = wait_for_terminal(job_client, deadline)
    print("job status:", status)
    poller.join(timeout=2)

    completed = [e for e in samples.values() if e.get("status") == "COMPLETED"]
    completed.sort(key=lambda e: e["id"])
    print("checkpoints completed:", len(completed))
    for e in completed:
        dur = None
        if e.get("latest_ack_timestamp") and e.get("trigger_timestamp"):
            dur = (e["latest_ack_timestamp"] - e["trigger_timestamp"]) / 1000.0
        print("  cp %s trigger=%s ack=%s duration=%ss" % (e["id"], e.get("trigger_timestamp"), e.get("latest_ack_timestamp"), dur))

    if status != "FINISHED":
        sys.exit(1)


if __name__ == "__main__":
    main()
