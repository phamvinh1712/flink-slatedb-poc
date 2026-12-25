"""Phase 5 step 1: the property the whole design exists for. Write a parent, hold its
child back well past any TTL that would matter (minutes here stands in for the hours/days
this buys in production, since retention is unbounded either way -- the mechanism being
tested is "does anything expire", not "how long can we wait in a test"), release the
child, and confirm the match still fires. Then repeat with `default_ttl` set in Settings
to something short, to prove the `Ttl.NO_EXPIRY()` pin at each call site is not merely
unset-and-lucky but actively overriding a hostile default. The control leg (unpinned
`Ttl.DEFAULT()` under the same hostile setting) forces a real compaction merge before
checking, since a plain point-get does not filter expired values in this SlateDB version
-- the built-in TTL retention filter runs only during compaction (confirmed independently
by the existing SlateDbTtlE2E.java).

    python probe_no_expiry.py <shard_root> --hold-seconds 120
"""

import argparse
import asyncio
import time

from slatedb.uniffi import (
    DbBuilder,
    FlushOptions,
    FlushType,
    ObjectStore,
    PutOptions,
    Settings,
    Ttl,
    WriteOptions,
)

from slatedb_join_job import child_key, child_range, decode_child_record_id, parent_key


async def run(shard_root, hold_seconds, with_hostile_default_ttl, use_default_ttl=False, force_compaction=False):
    store = ObjectStore.resolve("file:///")
    settings = Settings.default()
    if with_hostile_default_ttl:
        # A short default_ttl: if any call site forgot to pin Ttl.NO_EXPIRY(), this is
        # what would quietly start deleting join state.
        settings.set("default_ttl", "5000")  # milliseconds; None means no TTL by default
    if force_compaction:
        # Mirrors SlateDbTtlE2E.java: the built-in TTL retention filter runs only during
        # a compaction merge, not on a plain point-get and not on a plain flush. A tiny
        # L0 size plus an eager compactor poll makes the merge happen fast enough to test.
        settings.set("l0_sst_size_bytes", "4096")
        settings.set("compactor_options.poll_interval", '"200ms"')
    builder = DbBuilder(shard_root, store)
    builder.with_settings(settings)
    db = await builder.build()

    ttl = Ttl.DEFAULT() if use_default_ttl else Ttl.NO_EXPIRY()
    join_key = "late-match"
    await db.put_with_options(
        parent_key(join_key), b"parent-payload", PutOptions(ttl=ttl), WriteOptions(await_durable=True),
    )
    print("parent written at t=0, holding child for %ds" % hold_seconds, flush=True)
    await asyncio.sleep(hold_seconds)

    await db.put_with_options(
        child_key(join_key, hold_seconds, 0), b"child-payload", PutOptions(ttl=ttl),
        WriteOptions(await_durable=True),
    )

    if force_compaction:
        # Force a real compaction merge, same recipe as the Java test: flush, then write
        # enough distinct L0 SSTs to cross the compaction threshold, then wait for the
        # compactor's poll interval to run the merge (which runs the TTL retention filter).
        await db.flush_with_options(FlushOptions(flush_type=FlushType.MEM_TABLE))
        for i in range(12):
            for j in range(50):
                await db.put(("filler-%d-%d" % (i, j)).encode(), b"x")
            await db.flush_with_options(FlushOptions(flush_type=FlushType.MEM_TABLE))
        await asyncio.sleep(8)

    parent = await db.get(parent_key(join_key))
    child_ids = []
    it = await db.scan(child_range(join_key))
    while (kv := await it.next()) is not None:
        child_ids.append(decode_child_record_id(kv.key))

    matched = parent is not None and child_ids == [0]
    return matched, parent is not None, child_ids


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shard_root")
    parser.add_argument("--hold-seconds", type=int, default=120)
    args = parser.parse_args()

    matched1, p1, c1 = asyncio.run(run(args.shard_root + "/plain", args.hold_seconds, False))
    print(
        "[%s] plain db, Ttl.NO_EXPIRY(): parent_present=%s child_ids=%s"
        % ("PASS" if matched1 else "FAIL", p1, c1)
    )

    matched2, p2, c2 = asyncio.run(run(args.shard_root + "/hostile-ttl", args.hold_seconds, True))
    print(
        "[%s] hostile default_ttl=5s db, Ttl.NO_EXPIRY() pinned: parent_present=%s child_ids=%s"
        % ("PASS" if matched2 else "FAIL", p2, c2)
    )

    # Control: same hostile default_ttl, but WITHOUT the NO_EXPIRY pin (Ttl.DEFAULT()).
    # If this does NOT expire too, the pin above proves nothing -- this is what makes
    # the previous PASS meaningful rather than a no-op default_ttl doing nothing anyway.
    #
    # A plain point-get does NOT filter expired values in this SlateDB version -- confirmed
    # independently by SlateDbTtlE2E.java (its own comments: "the built-in TTL RetentionIterator
    # runs only during a compaction merge, not a plain flush"). So the control must force a
    # compaction the same way that test does, or it will read back present regardless of
    # whether default_ttl does anything at all -- which is exactly the false-negative this
    # control exists to rule out.
    matched3, p3, c3 = asyncio.run(
        run(
            args.shard_root + "/hostile-ttl-unpinned", args.hold_seconds, True,
            use_default_ttl=True, force_compaction=True,
        )
    )
    control_ok = not matched3
    print(
        "[%s] hostile default_ttl=5s db, Ttl.DEFAULT() (control, expected to be evicted by "
        "compaction): parent_present=%s child_ids=%s"
        % ("PASS" if control_ok else "FAIL", p3, c3)
    )

    raise SystemExit(0 if (matched1 and matched2 and control_ok) else 1)


if __name__ == "__main__":
    main()
