"""Phase 2: assertion script for the failover/at-least-once legs, a separate process
from the job itself, mirroring assert_join.py's structure and its "open, read, shutdown"
buffer-state lifecycle. See PYFLINK-JOIN-PLAN.md Phase 2 steps 2-5.

    python assert_failover.py restart <marker_dir>
    python assert_failover.py atleastonce <shard_root> <log_dir> [--num-keys N] [--children-per-key N] [--shards N]
    python assert_failover.py scan-invert <shard_root> <log_dir> [--num-keys N] [--children-per-key N] [--shards N]
    python assert_failover.py durability <shard_root> <attempts_log> [--shards N]
"""

import argparse
import asyncio
import collections
import glob
import os
import sys

from slatedb.uniffi import DbBuilder, KeyRange, ObjectStore

from assert_join import check, read_log_lines
from slatedb_join_job import child_range, decode_child_record_id, parent_key, shard_of

# assert_join.py's path_for_shard() does shard_root.lstrip("/") + "/shard-N" -- the same
# construction as SlateDbJoin._path(), and it hangs DbBuilder(...).build() indefinitely
# for the same reason (confirmed by probe_relpath_bridge.py, probe_predir_bridge.py, and
# probe_reopen_abs.py: relative paths hang whether inside a Flink/Beam worker or a bare
# standalone asyncio.run(), regardless of whether the shard directory is fresh or already
# populated; an absolute path to the SAME directory opens instantly). assert_join.py is
# Phase 1, out of scope to edit here, so this file re-implements the buffer-state read
# with an absolute path instead of importing assert_join's broken helper.


def path_for_shard(shard_root, shard):
    return os.path.abspath(shard_root) + "/shard-%d" % shard


async def read_shard_state(shard_root, shards, keys):
    store = ObjectStore.resolve("file:///")
    parent_present, child_ids_by_key, misplaced = {}, {}, []
    for shard in range(shards):
        db = await DbBuilder(path_for_shard(shard_root, shard), store).build()
        try:
            for k in keys:
                if shard_of(k, shards) != shard:
                    continue
                parent_present[k] = (await db.get(parent_key(k))) is not None
                ids = []
                it = await db.scan(child_range(k))
                while (kv := await it.next()) is not None:
                    ids.append(decode_child_record_id(kv.key))
                child_ids_by_key[k] = ids

            full = KeyRange(start=None, start_inclusive=True, end=None, end_inclusive=True)
            it = await db.scan(full)
            while (kv := await it.next()) is not None:
                owner = kv.key.split(b"\x00", 1)[0].decode()
                if owner in keys and shard_of(owner, shards) != shard:
                    misplaced.append((owner, shard))
        finally:
            await db.shutdown()
    return parent_present, child_ids_by_key, misplaced


def assert_buffer_state(shard_root, shards, num_keys, children_per_key):
    keys = ["k%d" % i for i in range(num_keys)]
    parent_present, child_ids_by_key, misplaced = asyncio.run(read_shard_state(shard_root, shards, keys))

    all_parents = all(parent_present.get(k) for k in keys)
    check(
        "buffer state: every key has exactly one parent row",
        all_parents,
        "missing: %s" % [k for k in keys if not parent_present.get(k)] if not all_parents else "",
    )

    bad = {}
    for i, k in enumerate(keys):
        expected = list(range(i * children_per_key, (i + 1) * children_per_key))
        actual = sorted(child_ids_by_key.get(k, []))
        if actual != expected:
            bad[k] = actual
    check(
        "buffer state: every key has exactly the %d expected child rows" % children_per_key,
        not bad,
        "mismatches: %s" % bad if bad else "",
    )

    check(
        "buffer state: no key's data appears in a shard other than shard_of(key)",
        not misplaced,
        "misplaced: %s" % misplaced if misplaced else "",
    )

    return not bad and all_parents and not misplaced


def assert_restart(marker_dir):
    paths = sorted(glob.glob("%s/subtask-*-attempts.log" % marker_dir))
    check("restart: at least one subtask wrote attempt markers", len(paths) > 0, "marker_dir=%s" % marker_dir)
    attempts_by_subtask = {}
    for path in paths:
        with open(path) as f:
            attempts = [int(line.split()[1]) for line in f if line.strip()]
        attempts_by_subtask[path] = attempts

    saw_attempt_0 = any(0 in a for a in attempts_by_subtask.values())
    saw_later_attempt = any(any(n > 0 for n in a) for a in attempts_by_subtask.values())
    check("restart: attempt 0 ran", saw_attempt_0, str(attempts_by_subtask))
    check(
        "restart: a later attempt (>=1) ran -- the job actually restarted",
        saw_later_attempt,
        str(attempts_by_subtask),
    )
    return saw_attempt_0 and saw_later_attempt


def assert_at_least_once(shard_root, log_dir, shards, num_keys, children_per_key):
    by_key = read_log_lines(log_dir)
    keys = ["k%d" % i for i in range(num_keys)]

    missing = [k for k in keys if not by_key.get(k)]
    check("at-least-once: every key was logged at least once", not missing, "missing: %s" % missing if missing else "")

    incomplete = []
    for k in keys:
        lines = by_key.get(k, [])
        if lines and len(lines[-1][3]) != children_per_key:
            incomplete.append((k, len(lines[-1][3])))
    check(
        "at-least-once: the last emission per key is complete (%d children)" % children_per_key,
        not incomplete,
        "incomplete: %s" % incomplete if incomplete else "",
    )

    # Duplicate emissions: a replayed record re-runs the exact same deterministic
    # put-then-scan and, absent any other concurrent write to that key in the replay
    # window, reproduces a byte-identical line. Exact-duplicate lines are therefore
    # direct evidence a replay happened, not just that the restart occurred.
    dup_count = 0
    dup_keys = set()
    for k, lines in by_key.items():
        hashable = [(pid, side, cc, tuple(ids)) for pid, side, cc, ids in lines]
        seen = collections.Counter(hashable)
        for line, n in seen.items():
            if n > 1:
                dup_count += n - 1
                dup_keys.add(k)
    check(
        "at-least-once: duplicate emissions are visible in the log (replay evidence)",
        dup_count > 0,
        "duplicate_lines=%d across keys=%s" % (dup_count, sorted(dup_keys)),
    )

    buffer_ok = assert_buffer_state(shard_root, shards, num_keys, children_per_key)
    return not missing and not incomplete and buffer_ok, dup_count


def assert_scan_invert(shard_root, log_dir, shards, num_keys, children_per_key):
    by_key = read_log_lines(log_dir)
    keys = ["k%d" % i for i in range(num_keys)]

    lost = []
    for k in keys:
        lines = by_key.get(k, [])
        best = max((len(ids) for _, _, _, ids in lines), default=0)
        if best != children_per_key:
            lost.append((k, best))

    # This is a negative leg (PYFLINK-JOIN-PLAN.md's honesty norm for the chain-off
    # race in Phase 1 step 7 applies here too): if the inversion does not reproduce a
    # lost match, that is reported as-is, not forced.
    check(
        "scan-invert: at least one key never reached a complete array in ANY emission (lost match)",
        len(lost) > 0,
        "lost: %s" % lost if lost else "no key lost a match in this run",
    )

    buffer_ok = assert_buffer_state(shard_root, shards, num_keys, children_per_key)
    check(
        "scan-invert: buffer rows are still exact despite lost matches in the join OUTPUT "
        "(the row layout durably persists regardless of scan timing; only the emitted "
        "array can miss a sibling that arrived in the race window)",
        buffer_ok,
    )
    return len(lost) > 0, lost


async def _read_durability_state(shard_root, shards, attempted):
    store = ObjectStore.resolve("file:///")
    landed_child = set()
    landed_parent = set()
    by_shard_keys = collections.defaultdict(set)
    for side, join_key, record_id in attempted:
        by_shard_keys[shard_of(join_key, shards)].add(join_key)

    for shard, keys in by_shard_keys.items():
        db = await DbBuilder(path_for_shard(shard_root, shard), store).build()
        try:
            for k in keys:
                if (await db.get(parent_key(k))) is not None:
                    landed_parent.add(k)
                it = await db.scan(child_range(k))
                while (kv := await it.next()) is not None:
                    landed_child.add((k, decode_child_record_id(kv.key)))
        finally:
            await db.shutdown()
    return landed_parent, landed_child


def assert_durability(shard_root, attempts_log_path, shards):
    attempted = []
    with open(attempts_log_path) as f:
        for line in f:
            parts = line.split()
            if len(parts) == 3:
                attempted.append((parts[0], parts[1], int(parts[2])))

    landed_parent, landed_child = asyncio.run(_read_durability_state(shard_root, shards, attempted))

    lost = []
    for side, join_key, record_id in attempted:
        if side == "A":
            if join_key not in landed_parent:
                lost.append((side, join_key, record_id))
        else:
            if (join_key, record_id) not in landed_child:
                lost.append((side, join_key, record_id))

    print(
        "durability: attempted=%d landed=%d lost=%d"
        % (len(attempted), len(attempted) - len(lost), len(lost))
    )
    # Recorded either way -- this leg's acceptance is "the outcome is recorded", not
    # "loss occurred". A non-durable write that still survives a hard kill (e.g. because
    # the process died after the async flush completed, or the OS page cache flushed
    # in time) is itself a valid, reportable outcome.
    check(
        "durability: outcome recorded (%d attempted, %d lost after non-graceful kill)"
        % (len(attempted), len(lost)),
        True,
        "lost=%s" % lost[:20] if lost else "no attempted write was lost",
    )
    return lost, attempted


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("check_name", choices=["restart", "atleastonce", "scan-invert", "durability"])
    parser.add_argument("shard_root_or_marker_dir")
    parser.add_argument("log_dir_or_attempts_log", nargs="?", default=None)
    parser.add_argument("--num-keys", type=int, default=20)
    parser.add_argument("--children-per-key", type=int, default=15)
    parser.add_argument("--shards", type=int, default=8)
    args = parser.parse_args()

    import assert_join as _aj

    if args.check_name == "restart":
        ok = assert_restart(args.shard_root_or_marker_dir)
        sys.exit(0 if ok else 1)
    elif args.check_name == "atleastonce":
        ok, _ = assert_at_least_once(
            args.shard_root_or_marker_dir, args.log_dir_or_attempts_log, args.shards, args.num_keys, args.children_per_key
        )
        sys.exit(1 if _aj.ANY_FAIL else 0)
    elif args.check_name == "scan-invert":
        assert_scan_invert(
            args.shard_root_or_marker_dir, args.log_dir_or_attempts_log, args.shards, args.num_keys, args.children_per_key
        )
        sys.exit(1 if _aj.ANY_FAIL else 0)
    else:
        assert_durability(args.shard_root_or_marker_dir, args.log_dir_or_attempts_log, args.shards)
        sys.exit(1 if _aj.ANY_FAIL else 0)


if __name__ == "__main__":
    main()
