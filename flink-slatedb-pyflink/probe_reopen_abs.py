import asyncio, sys
from slatedb.uniffi import DbBuilder, ObjectStore

path = sys.argv[1]

async def go():
    store = ObjectStore.resolve("file:///")
    print("opening", path, flush=True)
    db = await DbBuilder(path, store).build()
    print("opened OK", flush=True)
    v = await db.get(b"nonexistent-probe-key")
    print("get OK", v, flush=True)
    await db.shutdown()
    print("shutdown OK", flush=True)

asyncio.run(asyncio.wait_for(go(), timeout=20))
