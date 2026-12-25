"""Phase 1: the many-to-one join PoC. See PYFLINK-JOIN-PLAN.md §3a-§3f.

    JAVA_HOME=<temurin17> python slatedb_join_job.py <shard_root> <log_dir> \
        --sides {parent,child,both} [--num-keys N] [--children-per-key N] \
        [--shards N] [--parallelism N] [--chain-off]

Two sources tagged (A=parent, B=child) union into one row type, keyed by
shard_of(join_key) (never join_key itself, see §3a), then joined in
SlateDbJoin.async_invoke. Every emission is appended to a per-subtask log in
log_dir: "join_key parent_id emitter child_count child_id...". The log is the
test oracle; a SlateDB counter would collide under concurrent same-key
emissions and hide the very duplicates the tests look for (§3c, step 4 of
Phase 1).
"""

import argparse
import asyncio
import os
import random
import struct
import sys
import time
import zlib

from pyflink.common import Configuration
from pyflink.common.time import Time
from pyflink.common.typeinfo import Types
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import AsyncDataStream, StreamExecutionEnvironment
from pyflink.datastream.connectors.number_seq import NumberSequenceSource

from pyflink.datastream.functions import AsyncFunction
from slatedb.uniffi import DbBuilder, KeyRange, ObjectStore, PutOptions, Ttl, WriteOptions

SIDE_PARENT = "A"
SIDE_CHILD = "B"


def shard_of(join_key: str, shards: int) -> int:
    # Never Python's hash(): it is salted per process, so two workers disagree.
    return zlib.crc32(join_key.encode()) % shards


def parent_key(join_key: str) -> bytes:
    return join_key.encode() + b"\x00" + SIDE_PARENT.encode()


def child_key(join_key: str, event_ts: int, record_id: int) -> bytes:
    return (
        join_key.encode()
        + b"\x00"
        + SIDE_CHILD.encode()
        + struct.pack(">Q", event_ts)
        + struct.pack(">Q", record_id)
    )


def child_range(join_key: str) -> KeyRange:
    prefix = join_key.encode() + b"\x00" + SIDE_CHILD.encode()
    # 'C' (0x43) sorts right after 'B' (0x42) and after the delimiter, so this
    # bounds the scan to exactly this join_key's children.
    end = join_key.encode() + b"\x00C"
    return KeyRange(start=prefix, start_inclusive=True, end=end, end_inclusive=False)


def decode_child_record_id(key: bytes) -> int:
    return struct.unpack(">Q", key[-8:])[0]


class SlateDbJoin(AsyncFunction):
    def __init__(self, shard_root, log_dir, shards, max_children, chain_enabled, jitter=0.0, durable=True):
        self.shard_root = shard_root
        self.log_dir = log_dir
        self.shards = shards
        self.max_children = max_children
        self.chain_enabled = chain_enabled
        # Test-only: widens the window between "own write visible" and "read the
        # other side" so the race chaining prevents is deterministic rather than a
        # matter of scheduling luck, without touching the synchronization being
        # tested (§3c's negative leg, Phase 1 step 7).
        self.jitter = jitter
        self.durable = durable  # Phase 4 step 2: measure the durability flag's cost

    def open(self, runtime_context):
        self.store = ObjectStore.resolve("file:///")
        self.dbs = {}
        self.opening = {}
        self.pending = {}
        self.metric_parent_miss = runtime_context.get_metrics_group().counter("parent_miss")
        self.metric_truncated = runtime_context.get_metrics_group().counter("truncated")
        subtask = runtime_context.get_index_of_this_subtask()
        self.log_path = "%s/subtask-%d.log" % (self.log_dir, subtask)
        self.log_file = open(self.log_path, "a")

    def _path(self, shard):
        # A relative shard_root hangs DbBuilder.build() indefinitely instead of
        # failing cleanly (Phase 2 investigation); os.path.abspath() guards against
        # ever passing one, regardless of the caller's cwd.
        return os.path.abspath(self.shard_root) + "/shard-%d" % shard

    async def _db(self, shard):
        if shard not in self.dbs:
            # Memoize the in-progress task, not a bool: two coroutines that
            # both miss would otherwise open the same path and fence each
            # other (§3c).
            if shard not in self.opening:
                self.opening[shard] = asyncio.ensure_future(
                    DbBuilder(self._path(shard), self.store).build()
                )
            self.dbs[shard] = await self.opening[shard]
        return self.dbs[shard]

    async def async_invoke(self, keyed_row):
        # A KeyedStream feeding AsyncFunction wraps each value as Row(f0=key, f1=value);
        # unwrap it to the actual join row.
        side, join_key, record_id, event_ts, payload = keyed_row.f1
        if not self.chain_enabled:
            return await self._step(side, join_key, record_id, event_ts, payload)

        # Per-key chain (§3c, §3d): emissions for a key are strictly ordered
        # and each array is a superset of the previous one.
        previous = self.pending.get(join_key)
        task = asyncio.ensure_future(
            self._chained_step(side, join_key, record_id, event_ts, payload, previous)
        )
        self.pending[join_key] = task
        try:
            return await task
        finally:
            if self.pending.get(join_key) is task:
                del self.pending[join_key]

    async def _chained_step(self, side, join_key, record_id, event_ts, payload, previous):
        if previous is not None:
            try:
                await previous  # a failed predecessor must not block the key
            except Exception:
                pass
        return await self._step(side, join_key, record_id, event_ts, payload)

    async def _step(self, side, join_key, record_id, event_ts, payload):
        db = await self._db(shard_of(join_key, self.shards))

        if self.jitter:
            # Randomized, not fixed: scatters sibling coroutines' own-write
            # completion times across a wide window so writes and reads from
            # DIFFERENT same-key coroutines genuinely interleave, instead of all
            # racing to complete their own write near-instantly before any delay
            # has a chance to matter (§3c's negative leg, Phase 1 step 7).
            await asyncio.sleep(random.uniform(0, self.jitter))

        if side == SIDE_CHILD:
            await db.put_with_options(
                child_key(join_key, event_ts, record_id),
                payload.encode(),
                PutOptions(ttl=Ttl.NO_EXPIRY()),
                WriteOptions(await_durable=self.durable),
            )
            if self.jitter:
                await asyncio.sleep(self.jitter)
            parent = await db.get(parent_key(join_key))
            if parent is None:
                self.metric_parent_miss.inc()
                return []  # inner join: the parent's own arrival will collect this child
        else:
            await db.put_with_options(
                parent_key(join_key),
                payload.encode(),
                PutOptions(ttl=Ttl.NO_EXPIRY()),
                WriteOptions(await_durable=self.durable),
            )
            if self.jitter:
                await asyncio.sleep(self.jitter)
            parent = payload.encode()

        child_ids = []
        truncated = False
        it = await db.scan(child_range(join_key))
        while (kv := await it.next()) is not None:
            if len(child_ids) >= self.max_children:
                truncated = True
                self.metric_truncated.inc()
                break
            child_ids.append(decode_child_record_id(kv.key))
            if self.jitter:
                # Probes whether a long-lived iterator is a frozen snapshot (misses
                # writes that land mid-iteration) or a live view (picks them up).
                await asyncio.sleep(self.jitter)

        self.log_file.write(
            "%s %s %s %d %s\n"
            % (join_key, parent.decode(), side, len(child_ids), " ".join(map(str, child_ids)))
        )
        self.log_file.flush()
        return []

    def close(self):
        self.log_file.close()

        async def _shutdown_all():
            for db in self.dbs.values():
                await db.shutdown()

        try:
            asyncio.run(_shutdown_all())
        except RuntimeError:
            pass  # harness event loop already closed; the process is exiting anyway


def make_row(side, num_keys, children_per_key, n):
    if side == SIDE_PARENT:
        join_key = "k%d" % n
        return (SIDE_PARENT, join_key, n, n, "parent-%d" % n)
    else:
        join_key = "k%d" % (n // children_per_key)
        return (SIDE_CHILD, join_key, n, n, "child-%d" % n)


def build_source(env, side, num_keys, children_per_key):
    if side == SIDE_PARENT:
        count = num_keys
    else:
        count = num_keys * children_per_key
    source = env.from_source(
        NumberSequenceSource(0, count - 1),
        WatermarkStrategy.no_watermarks(),
        "seq-%s" % side,
    )
    return source.map(
        lambda n, side=side: make_row(side, num_keys, children_per_key, n),
        output_type=Types.PICKLED_BYTE_ARRAY(),
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shard_root")
    parser.add_argument("log_dir")
    parser.add_argument("--sides", choices=["parent", "child", "both"], default="both")
    parser.add_argument("--num-keys", type=int, default=20)
    parser.add_argument("--children-per-key", type=int, default=15)
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--max-children", type=int, default=1000)
    parser.add_argument("--parallelism", type=int, default=1)
    parser.add_argument("--chain-off", action="store_true")
    parser.add_argument("--jitter", type=float, default=0.0)
    parser.add_argument("--capacity", type=int, default=100)
    parser.add_argument("--durable", choices=["true", "false"], default="true")
    args = parser.parse_args()

    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    config.set_string(
        "execution.checkpointing.checkpoints-after-tasks-finish.enabled", "true"
    )
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(args.parallelism)

    if args.sides == "both":
        parent = build_source(env, SIDE_PARENT, args.num_keys, args.children_per_key)
        child = build_source(env, SIDE_CHILD, args.num_keys, args.children_per_key)
        source = parent.union(child)
    elif args.sides == "parent":
        source = build_source(env, SIDE_PARENT, args.num_keys, args.children_per_key)
    else:
        source = build_source(env, SIDE_CHILD, args.num_keys, args.children_per_key)

    keyed = source.key_by(
        lambda row: shard_of(row[1], args.shards), key_type=Types.INT()
    )
    joined = AsyncDataStream.unordered_wait(
        keyed,
        SlateDbJoin(
            args.shard_root,
            args.log_dir,
            args.shards,
            args.max_children,
            not args.chain_off,
            args.jitter,
            args.durable == "true",
        ),
        Time.seconds(120),
        args.capacity,
    )
    joined.map(lambda v: v, output_type=Types.PICKLED_BYTE_ARRAY())

    start = time.time()
    env.execute("slatedb_join_job[%s]" % args.sides)
    print("wall_seconds %.3f" % (time.time() - start), flush=True)


if __name__ == "__main__":
    main()
