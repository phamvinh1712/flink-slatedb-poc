"""Phase 4 step 2: the async shape's side of the throughput/latency comparison.
Wraps SlateDbJoin's _step to record one wall-clock sample per record to a per-subtask
CSV, the same measurement CoProcessJoin's bench writes, so the two shapes are comparable
on identical inputs.

    JAVA_HOME=<temurin17> python bench_async_join.py <shard_root> <log_dir> \
        [--num-keys N] [--children-per-key N] [--shards N] [--parallelism N] \
        [--capacity N] [--durable {true,false}]
"""

import argparse
import sys
import time

from pyflink.common import Configuration
from pyflink.common.time import Time
from pyflink.common.typeinfo import Types
from pyflink.datastream import AsyncDataStream, StreamExecutionEnvironment

from slatedb_join_job import SIDE_CHILD, SIDE_PARENT, SlateDbJoin, build_source, shard_of


class LatencyJoin(SlateDbJoin):
    def open(self, runtime_context):
        super().open(runtime_context)
        subtask = runtime_context.get_index_of_this_subtask()
        self.latency_file = open("%s/latency-%d.csv" % (self.log_dir, subtask), "a")

    def close(self):
        self.latency_file.close()
        super().close()

    async def _step(self, side, join_key, record_id, event_ts, payload):
        start = time.perf_counter()
        result = await super()._step(side, join_key, record_id, event_ts, payload)
        self.latency_file.write("%.6f\n" % (time.perf_counter() - start))
        self.latency_file.flush()
        return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shard_root")
    parser.add_argument("log_dir")
    parser.add_argument("--num-keys", type=int, default=20)
    parser.add_argument("--children-per-key", type=int, default=15)
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--max-children", type=int, default=1000)
    parser.add_argument("--parallelism", type=int, default=1)
    parser.add_argument("--capacity", type=int, default=100)
    parser.add_argument("--durable", choices=["true", "false"], default="true")
    args = parser.parse_args()

    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(args.parallelism)

    parent = build_source(env, SIDE_PARENT, args.num_keys, args.children_per_key)
    child = build_source(env, SIDE_CHILD, args.num_keys, args.children_per_key)
    source = parent.union(child)

    keyed = source.key_by(lambda row: shard_of(row[1], args.shards), key_type=Types.INT())
    joined = AsyncDataStream.unordered_wait(
        keyed,
        LatencyJoin(
            args.shard_root, args.log_dir, args.shards, args.max_children, True, 0.0,
            args.durable == "true",
        ),
        Time.seconds(120),
        args.capacity,
    )
    joined.map(lambda v: v, output_type=Types.PICKLED_BYTE_ARRAY())

    start = time.time()
    env.execute("bench_async_join[parallelism=%d,capacity=%d]" % (args.parallelism, args.capacity))
    print("wall_seconds %.3f" % (time.time() - start), flush=True)


if __name__ == "__main__":
    main()
