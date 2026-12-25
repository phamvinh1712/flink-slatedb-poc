"""Is a SlateDB iterator a frozen snapshot or a live view? Decides why chain-off never failed."""
import asyncio, struct, tempfile
from slatedb.uniffi import DbBuilder, KeyRange, ObjectStore

K = lambda i: b"k\x00B" + struct.pack(">Q", i)

async def main():
    root = tempfile.mkdtemp(prefix="iterlive-").lstrip("/")
    db = await DbBuilder(root + "/g0", ObjectStore.resolve("file:///")).build()
    for i in (2, 4, 6):
        await db.put(K(i), b"v")

    rng = KeyRange(start=b"k\x00B", start_inclusive=True, end=b"k\x00C", end_inclusive=False)
    it = await db.scan(rng)
    first = await it.next()
    print("first item:", struct.unpack(">Q", first.key[-8:])[0], "(cursor now past slot 1-2)")

    await db.put(K(1), b"late-behind")   # sorts behind the cursor
    await db.put(K(3), b"late-ahead")    # sorts ahead of the cursor
    await db.put(K(5), b"late-ahead")

    seen = []
    while (kv := await it.next()) is not None:
        seen.append(struct.unpack(">Q", kv.key[-8:])[0])
    print("rest of in-progress scan:", seen)
    print("  -> ahead-of-cursor writes (3,5) visible?", 3 in seen and 5 in seen)
    print("  -> behind-cursor write (1) visible?", 1 in seen)

    it2 = await db.scan(rng)
    fresh = []
    while (kv := await it2.next()) is not None:
        fresh.append(struct.unpack(">Q", kv.key[-8:])[0])
    print("fresh scan:", fresh)
    await db.shutdown()

asyncio.run(main())
