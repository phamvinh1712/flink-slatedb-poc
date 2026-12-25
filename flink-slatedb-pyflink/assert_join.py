"""Phase 1 steps 5-6: assertion script for the join PoC, a separate process from the
job itself. Reads the append logs for the output assertions (per leg, see
PYFLINK-JOIN-PLAN.md Phase 1 step 1) and the shard databases directly via `DbBuilder`,
mirroring the Java probes' `readCounts` open/read/shutdown pattern, for the buffer-state
assertions. Prints PASS/FAIL lines and exits non-zero on failure, matching the Java
probe style.

    python assert_join.py leg1 <shard_root> <log_dir> [--num-keys N] [--children-per-key N] [--shards N]
    python assert_join.py leg2 <shard_root> <log_dir> [--num-keys N] [--children-per-key N] [--shards N] [--expect-fail]

--expect-fail is for the chain-off negative leg (step 7): it inverts the exit-code
verdict on the ordering assertions only (a negative test that itself "passes" without
observing breakage is the failure), while the buffer-state assertions -- which chaining
does not affect, since every write still lands durably regardless of read ordering --
are still required to pass either way.
"""

import argparse
import asyncio
import glob
import os
import sys

from slatedb.uniffi import DbBuilder, KeyRange, ObjectStore
from slatedb_join_job import child_range, decode_child_record_id, parent_key, shard_of

ANY_FAIL = False


def check(desc, ok, detail=""):
    global ANY_FAIL
    print("[%s] %s%s" % ("PASS" if ok else "FAIL", desc, ("  (%s)" % detail) if detail else ""))
    if not ok:
        ANY_FAIL = True
    return ok


def read_log_lines(log_dir):
    """[(join_key, parent_id, side, child_count, child_ids)] per subtask file, in
    append order. All lines for one join_key live in exactly one file, since key_by
    pins a key to one subtask deterministically."""
    by_key = {}
    for path in sorted(glob.glob("%s/subtask-*.log" % log_dir)):
        with open(path) as f:
            for raw in f:
                raw = raw.strip()
                if not raw:
                    continue
                parts = raw.split(" ")
                join_key, parent_id, side, child_count = parts[0], parts[1], parts[2], int(parts[3])
                child_ids = [int(x) for x in parts[4:]]
                by_key.setdefault(join_key, []).append((parent_id, side, child_count, child_ids))
    return by_key


def path_for_shard(shard_root, shard):
    return os.path.abspath(shard_root) + "/shard-%d" % shard


async def read_shard_state(shard_root, shards, keys):
    """Open each shard db, read this run's keys plus a full scan for the
    no-cross-shard-leakage check, then shut down -- same lifecycle as the Java
    probes' readCounts: open, read, shutdown, nothing left running."""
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

    # record_id is deterministic (make_row), so each key's final id set is a fixed
    # contiguous range regardless of interleaving order or job parallelism -- this
    # doubles as the "same final arrays every time" cross-run check (Phase 1
    # acceptance item 4): rerun this function against each parallelism's shard root
    # and every one must match this same expected set.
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


def assert_leg1(by_key, num_keys, children_per_key):
    keys = ["k%d" % i for i in range(num_keys)]

    total_lines = sum(len(by_key.get(k, [])) for k in keys)
    check(
        "leg1: exactly one log line per key (%d total)" % num_keys,
        total_lines == num_keys and all(len(by_key.get(k, [])) == 1 for k in keys),
        "total=%d, per-key counts=%s" % (total_lines, {k: len(by_key.get(k, [])) for k in keys}),
    )

    exact = []
    for i, k in enumerate(keys):
        lines = by_key.get(k, [])
        if not lines:
            exact.append((k, "no line"))
            continue
        parent_id, side, child_count, child_ids = lines[0]
        expected_ids = list(range(i * children_per_key, (i + 1) * children_per_key))
        if child_count != children_per_key or child_ids != expected_ids or parent_id != "parent-%d" % i:
            exact.append((k, "parent_id=%s count=%d ids=%s" % (parent_id, child_count, child_ids)))
    check(
        "leg1: every parent's array holds exactly %d children in event-time order" % children_per_key,
        not exact,
        "mismatches: %s" % exact if exact else "",
    )


def assert_leg2(by_key, num_keys, children_per_key, expect_fail):
    keys = ["k%d" % i for i in range(num_keys)]

    missing = [k for k in keys if not by_key.get(k)]
    check("leg2: every key was logged at least once", not missing, "missing: %s" % missing if missing else "")

    non_monotonic, not_nested, incomplete = [], [], []
    for k in keys:
        lines = by_key.get(k, [])
        prev_ids = None
        for parent_id, side, child_count, child_ids in lines:
            ids_set = set(child_ids)
            if prev_ids is not None:
                if child_count < len(prev_ids):
                    non_monotonic.append(k)
                if not ids_set.issuperset(prev_ids):
                    not_nested.append(k)
            prev_ids = ids_set
        if lines and len(lines[-1][3]) != children_per_key:
            incomplete.append((k, len(lines[-1][3])))

    ordering_ok = True
    ordering_ok &= check(
        "leg2: arrays grow monotonically per key (non-decreasing count)",
        not non_monotonic,
        "keys: %s" % sorted(set(non_monotonic)) if non_monotonic else "",
    )
    ordering_ok &= check(
        "leg2: each array is a superset of the previous one for its key",
        not not_nested,
        "keys: %s" % sorted(set(not_nested)) if not_nested else "",
    )
    ordering_ok &= check(
        "leg2: the last emission per key is complete (%d children)" % children_per_key,
        not incomplete,
        "incomplete: %s" % incomplete if incomplete else "",
    )

    if expect_fail:
        check(
            "leg2 (chain-off): ordering assertions were expected to fail, and did",
            not ordering_ok,
            "" if not ordering_ok else "chain-off run did not reproduce the race -- rerun or widen the data size",
        )
    return ordering_ok


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("leg", choices=["leg1", "leg2"])
    parser.add_argument("shard_root")
    parser.add_argument("log_dir")
    parser.add_argument("--num-keys", type=int, default=20)
    parser.add_argument("--children-per-key", type=int, default=15)
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--expect-fail", action="store_true")
    args = parser.parse_args()

    by_key = read_log_lines(args.log_dir)

    if args.leg == "leg1":
        assert_leg1(by_key, args.num_keys, args.children_per_key)
        buffer_ok = assert_buffer_state(args.shard_root, args.shards, args.num_keys, args.children_per_key)
        sys.exit(1 if ANY_FAIL else 0)
    else:
        ordering_ok = assert_leg2(by_key, args.num_keys, args.children_per_key, args.expect_fail)
        buffer_ok = assert_buffer_state(args.shard_root, args.shards, args.num_keys, args.children_per_key)
        if args.expect_fail:
            sys.exit(1 if (ordering_ok or not buffer_ok) else 0)
        sys.exit(1 if ANY_FAIL else 0)


if __name__ == "__main__":
    main()
