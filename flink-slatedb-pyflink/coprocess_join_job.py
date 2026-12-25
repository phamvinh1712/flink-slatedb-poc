"""Phase 4 step 1: the KeyedCoProcessFunction baseline, same key layout and
write-before-scan rule as SlateDbJoin (slatedb_join_job.py), but synchronous per record:
one event loop per instance, `loop.run_until_complete` per call. No per-key chain needed --
`process_element1`/`process_element2` already serialize one record at a time per subtask,
which is exactly the cost this baseline exists to measure against the async shape's
overlap.

    JAVA_HOME=<temurin17> python coprocess_join_job.py <shard_root> <log_dir> \
        [--num-keys N] [--children-per-key N] [--shards N] [--parallelism N] \
        [--durable {true,false}]
"""

import argparse
import asyncio
import os
import sys
import time

from pyflink.common import Configuration
from pyflink.common.typeinfo import Types
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.number_seq import NumberSequenceSource
from pyflink.datastream.functions import CoProcessFunction
from slatedb.uniffi import DbBuilder, ObjectStore, PutOptions, Ttl, WriteOptions

from slatedb_join_job import (
    SIDE_CHILD,
    SIDE_PARENT,
    child_range,
    decode_child_record_id,
    make_row,
    parent_key,
    shard_of,
)


class CoProcessJoin(CoProcessFunction):
    def __init__(self, shard_root, log_dir, shards, max_children, durable):
        self.shard_root = shard_root
        self.log_dir = log_dir
        self.shards = shards
        self.max_children = max_children
        self.durable = durable

    def open(self, runtime_context):
        self.store = ObjectStore.resolve("file:///")
        self.dbs = {}
        self.loop = asyncio.new_event_loop()
        self.metric_parent_miss = runtime_context.get_metrics_group().counter("parent_miss")
        self.metric_truncated = runtime_context.get_metrics_group().counter("truncated")
        subtask = runtime_context.get_index_of_this_subtask()
        self.log_path = "%s/subtask-%d.log" % (self.log_dir, subtask)
        self.log_file = open(self.log_path, "a")
        self.latency_path = "%s/latency-%d.csv" % (self.log_dir, subtask)
        self.latency_file = open(self.latency_path, "a")

    def _path(self, shard):
        return os.path.abspath(self.shard_root) + "/shard-%d" % shard

    def _db(self, shard):
        if shard not in self.dbs:
            self.dbs[shard] = self.loop.run_until_complete(
                DbBuilder(self._path(shard), self.store).build()
            )
        return self.dbs[shard]

    def _step(self, side, join_key, record_id, event_ts, payload):
        start = time.perf_counter()
        db = self._db(shard_of(join_key, self.shards))

        async def go():
            if side == SIDE_CHILD:
                from slatedb_join_job import child_key

                await db.put_with_options(
                    child_key(join_key, event_ts, record_id),
                    payload.encode(),
                    PutOptions(ttl=Ttl.NO_EXPIRY()),
                    WriteOptions(await_durable=self.durable),
                )
                parent = await db.get(parent_key(join_key))
                if parent is None:
                    self.metric_parent_miss.inc()
                    return None
            else:
                await db.put_with_options(
                    parent_key(join_key),
                    payload.encode(),
                    PutOptions(ttl=Ttl.NO_EXPIRY()),
                    WriteOptions(await_durable=self.durable),
                )
                parent = payload.encode()

            child_ids = []
            it = await db.scan(child_range(join_key))
            while (kv := await it.next()) is not None:
                if len(child_ids) >= self.max_children:
                    self.metric_truncated.inc()
                    break
                child_ids.append(decode_child_record_id(kv.key))
            return parent, child_ids

        result = self.loop.run_until_complete(go())
        elapsed = time.perf_counter() - start
        self.latency_file.write("%.6f\n" % elapsed)
        if result is not None:
            parent, child_ids = result
            self.log_file.write(
                "%s %s %s %d %s\n"
                % (join_key, parent.decode(), side, len(child_ids), " ".join(map(str, child_ids)))
            )
        self.log_file.flush()
        self.latency_file.flush()

    def process_element1(self, value, ctx):
        # tagged side A (parent)
        side, join_key, record_id, event_ts, payload = value
        self._step(side, join_key, record_id, event_ts, payload)
        return []

    def process_element2(self, value, ctx):
        # tagged side B (child)
        side, join_key, record_id, event_ts, payload = value
        self._step(side, join_key, record_id, event_ts, payload)
        return []

    def close(self):
        self.log_file.close()
        self.latency_file.close()
        for db in self.dbs.values():
            self.loop.run_until_complete(db.shutdown())
        self.loop.close()


def build_source(env, side, num_keys, children_per_key):
    if side == SIDE_PARENT:
        count = num_keys
    else:
        count = num_keys * children_per_key
    source = env.from_source(
        NumberSequenceSource(0, count - 1), WatermarkStrategy.no_watermarks(), "seq-%s" % side
    )
    return source.map(
        lambda n, side=side: make_row(side, num_keys, children_per_key, n),
        output_type=Types.PICKLED_BYTE_ARRAY(),
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shard_root")
    parser.add_argument("log_dir")
    parser.add_argument("--num-keys", type=int, default=20)
    parser.add_argument("--children-per-key", type=int, default=15)
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--max-children", type=int, default=1000)
    parser.add_argument("--parallelism", type=int, default=1)
    parser.add_argument("--durable", choices=["true", "false"], default="true")
    args = parser.parse_args()

    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(args.parallelism)

    parent = build_source(env, SIDE_PARENT, args.num_keys, args.children_per_key)
    child = build_source(env, SIDE_CHILD, args.num_keys, args.children_per_key)

    keyed_parent = parent.key_by(lambda row: shard_of(row[1], args.shards), key_type=Types.INT())
    keyed_child = child.key_by(lambda row: shard_of(row[1], args.shards), key_type=Types.INT())

    joined = keyed_parent.connect(keyed_child).process(
        CoProcessJoin(
            args.shard_root, args.log_dir, args.shards, args.max_children, args.durable == "true"
        ),
        output_type=Types.PICKLED_BYTE_ARRAY(),
    )
    joined.map(lambda v: v, output_type=Types.PICKLED_BYTE_ARRAY())

    start = time.time()
    env.execute("coprocess_join_job[parallelism=%d]" % args.parallelism)
    print("wall_seconds %.3f" % (time.time() - start), flush=True)


if __name__ == "__main__":
    main()
