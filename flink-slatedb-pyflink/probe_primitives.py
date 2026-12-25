"""Does the SlateDB Python binding expose everything the Java state backend relies on?

Runs the same primitives `flink-slatedb-backend` uses, against a local `file:///` store,
and prints PASS/FAIL per check in the style of the Java e2e probes. Exit code is 0 only
if every check passes.

    pip install "slatedb==0.14.1"
    python probe_primitives.py

Async model: `ObjectStore.resolve`, `AdminBuilder.build`,
`admin.create_clone_builder_from_source` and every `with_*` mutator are synchronous.
`DbBuilder.build`, `CloneBuilder.build`, `DbReaderBuilder.build`, all `Db`/`DbReader`
operations, all `Admin` operations and iterator `next` are coroutines. Same split as the
Java binding, where `AdminBuilder.build()` also returns directly while
`DbBuilder.build()` returns a future.
"""

import asyncio
import sys
import tempfile

from slatedb.uniffi import (
    AdminBuilder,
    CheckpointOptions,
    CloneSourceSpec,
    DbBuilder,
    DbReaderBuilder,
    DefaultMetricsRecorder,
    FlushOptions,
    FlushType,
    KeyRange,
    ObjectStore,
    PutOptions,
    Settings,
    Ttl,
    WriteBatch,
    WriteOptions,
)

ok = True


def check(name, cond, detail=""):
    global ok
    print(("  [PASS] " if cond else "  [FAIL] ") + name + (" | " + detail if detail else ""))
    if not cond:
        ok = False


async def main():
    root = tempfile.mkdtemp(prefix="slatedb-probe-")
    store = ObjectStore.resolve("file:///")
    # A file:/// store takes an absolute path minus its leading slash, same as the
    # Java side does when it builds a root path.
    path = root.lstrip("/") + "/g0"

    recorder = DefaultMetricsRecorder()
    builder = DbBuilder(path, store)
    builder.with_metrics_recorder(recorder)
    settings = Settings.default()
    # Values go through `set` as JSON, so a duration is a quoted string. This is the
    # same idiom SlateDbSettingsBuilder uses; `from_json_string` wants a complete
    # settings document and rejects a partial one.
    settings.set("flush_interval", '"1s"')
    builder.with_settings(settings)
    db = await builder.build()
    print("opened", path)

    await db.put(b"\x00\x01k1", b"v1")
    check("put/get", (await db.get(b"\x00\x01k1")) == b"v1")

    batch = WriteBatch()
    batch.put(b"\x00\x02k2", b"v2")
    batch.put(b"\x7f\x03k3", b"v3")
    await db.write_with_options(batch, WriteOptions(await_durable=False))
    check("batch write, non-durable", (await db.get(b"\x7f\x03k3")) == b"v3")

    await db.put_with_options(
        b"\x00\x04ttl", b"vt", PutOptions(ttl=Ttl.EXPIRE_AFTER_TICKS(60_000)),
        WriteOptions(await_durable=False))
    check("ttl put", (await db.get(b"\x00\x04ttl")) == b"vt")

    iterator = await db.scan(
        KeyRange(start=b"\x00\x01", start_inclusive=True, end=b"\x00\x03", end_inclusive=False))
    seen = []
    while (kv := await iterator.next()) is not None:
        seen.append(kv.key)
    check("range scan clips to bounds", len(seen) == 2, str(seen))

    await db.flush_with_options(FlushOptions(flush_type=FlushType.MEM_TABLE))
    check("flush MEM_TABLE", True)

    admin = AdminBuilder(path, store).build()
    created = await admin.create_detached_checkpoint(
        CheckpointOptions(lifetime_ms=None, source=None, name="flink-cp-1"))
    check("named detached checkpoint", created.id is not None, "id=" + str(created.id))

    pins = await admin.list_checkpoints(None)
    named = [c for c in pins if c.name == "flink-cp-1"]
    check("list_checkpoints sees the name", len(named) == 1,
          str([(c.name, c.expire_time_secs) for c in pins]))
    check("lifetime_ms None means unbounded", all(c.expire_time_secs is None for c in named))
    await admin.refresh_checkpoint(created.id, 600_000)
    check("refresh_checkpoint", True)
    check("read_manifest works as an existence probe", (await admin.read_manifest(None)) is not None)

    reader_builder = DbReaderBuilder(path, store)
    reader_builder.with_checkpoint_id(created.id)
    reader = await reader_builder.build()
    check("DbReader pinned at a checkpoint", (await reader.get(b"\x00\x01k1")) == b"v1")
    await reader.shutdown()

    # The rescale primitive: clone a checkpoint into a new path, clipped to a key range.
    clone_path = root.lstrip("/") + "/clone0"
    projection = KeyRange(start=b"\x00", start_inclusive=True, end=b"\x01", end_inclusive=False)
    clone = admin.create_clone_builder_from_source(
        CloneSourceSpec(path=path, checkpoint=created.id, projection_range=projection))
    clone.with_clone_path(clone_path)
    clone.with_object_store(store)
    clone.with_projection_range(projection)
    await clone.build()
    cloned = await DbBuilder(clone_path, store).build()
    check("clone keeps an in-range key", (await cloned.get(b"\x00\x01k1")) == b"v1")
    outside = await cloned.get(b"\x7f\x03k3")
    check("clone drops an out-of-range key", outside is None, "got " + repr(outside))
    await cloned.shutdown()

    metrics = [m.name for m in recorder.snapshot()]
    check("metrics readable through the recorder", len(metrics) > 0, str(metrics[:4]))

    # Single-writer fencing: the second writer wins and the first one's next write dies.
    second = await DbBuilder(path, store).build()
    outcome = "no error"
    try:
        await db.put(b"\x00\x01zz", b"after-fence")
    except BaseException as e:  # noqa: BLE001 - the point is to see whatever it throws
        outcome = "%s reason=%s %s" % (type(e).__name__, getattr(e, "reason", "?"), e)
    check("second writer fences the first", outcome != "no error", outcome)
    await second.shutdown()
    try:
        await db.shutdown()
    except BaseException as e:  # noqa: BLE001
        print("   (shutdown of the fenced handle raised, expected:", type(e).__name__ + ")")

    print("RESULT:", "ALL PASS" if ok else "SOME FAIL")


asyncio.run(main())
sys.exit(0 if ok else 1)
