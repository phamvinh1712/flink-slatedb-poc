"""Phase 3: rescale and fencing. See PYFLINK-JOIN-PLAN.md's Phase 3.

Reuses SlateDbJoin's key layout and step logic from slatedb_join_job.py, adding:
  - a fence log (one line per CloseReason.FENCED a write hits, with the shard id),
    re-raising afterward so a fence fails the job loudly rather than swallowing it;
  - --by-key, which keys the stream by the raw join_key instead of shard_of(join_key),
    the negative leg from step 3: two different keys that collide on the same shard
    number can now land on two different subtasks, both opening the same shard path.

    JAVA_HOME=<temurin17> python rescale_fence_job.py <shard_root> <log_dir> <fence_log> \
        [--num-keys N] [--children-per-key N] [--shards N] [--parallelism N] \
        [--jitter S] [--by-key]
"""

import argparse
import sys

from pyflink.common import Configuration
from pyflink.common.time import Time
from pyflink.common.typeinfo import Types
from pyflink.datastream import AsyncDataStream, StreamExecutionEnvironment
from slatedb.uniffi import Error

from slatedb_join_job import SIDE_PARENT, SlateDbJoin, build_source, shard_of


class FencingJoin(SlateDbJoin):
    def __init__(self, shard_root, log_dir, fence_log_path, shards, max_children, jitter=0.0):
        super().__init__(shard_root, log_dir, shards, max_children, chain_enabled=True, jitter=jitter)
        self.fence_log_path = fence_log_path

    def open(self, runtime_context):
        super().open(runtime_context)
        self.fence_log_file = open(self.fence_log_path, "a")

    def close(self):
        self.fence_log_file.close()
        super().close()

    async def _step(self, side, join_key, record_id, event_ts, payload):
        try:
            return await super()._step(side, join_key, record_id, event_ts, payload)
        except Error.Closed as e:
            shard = shard_of(join_key, self.shards)
            self.fence_log_file.write(
                "shard=%d join_key=%s reason=%s message=%s\n" % (shard, join_key, e.reason, e)
            )
            self.fence_log_file.flush()
            raise


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shard_root")
    parser.add_argument("log_dir")
    parser.add_argument("fence_log")
    parser.add_argument("--sides", choices=["parent", "child", "both"], default="both")
    parser.add_argument("--num-keys", type=int, default=20)
    parser.add_argument("--children-per-key", type=int, default=15)
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--max-children", type=int, default=1000)
    parser.add_argument("--parallelism", type=int, default=1)
    parser.add_argument("--jitter", type=float, default=0.0)
    parser.add_argument("--by-key", action="store_true")
    parser.add_argument("--rest-port", type=int, default=8091)
    args = parser.parse_args()

    config = Configuration()
    config.set_string("python.executable", sys.executable)
    config.set_string("python.client.executable", sys.executable)
    config.set_string("rest.port", str(args.rest_port))
    config.set_string("execution.checkpointing.checkpoints-after-tasks-finish.enabled", "true")
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(args.parallelism)

    if args.sides == "both":
        parent = build_source(env, SIDE_PARENT, args.num_keys, args.children_per_key)
        child = build_source(env, "B", args.num_keys, args.children_per_key)
        source = parent.union(child)
    elif args.sides == "parent":
        source = build_source(env, SIDE_PARENT, args.num_keys, args.children_per_key)
    else:
        source = build_source(env, "B", args.num_keys, args.children_per_key)

    if args.by_key:
        # Negative leg (step 3): key by the raw join_key, not shard_of(join_key), so
        # two keys sharing a shard number can be pinned to two different subtasks,
        # each of which opens that shard's path independently.
        keyed = source.key_by(lambda row: row[1], key_type=Types.STRING())
    else:
        keyed = source.key_by(lambda row: shard_of(row[1], args.shards), key_type=Types.INT())

    joined = AsyncDataStream.unordered_wait(
        keyed,
        FencingJoin(
            args.shard_root, args.log_dir, args.fence_log, args.shards, args.max_children, args.jitter
        ),
        Time.seconds(120),
        100,
    )
    joined.map(lambda v: v, output_type=Types.PICKLED_BYTE_ARRAY())

    job_client = env.execute_async("rescale_fence_job[parallelism=%d,by_key=%s]" % (args.parallelism, args.by_key))
    print("job id %s" % job_client.get_job_id(), flush=True)
    try:
        result = job_client.get_job_execution_result().result()
        print("job finished:", result, flush=True)
    except Exception as e:
        # Expected for a driver-initiated cancel (step 1) and for the negative
        # leg's forced double-writer (step 3), which must fail loudly.
        print("job ended with exception: %s" % e, flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
