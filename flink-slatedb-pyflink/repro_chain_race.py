"""Reproduce the §3c emission-order inversion against real SlateDB, chain off vs on.
The one jitter placement Phase 1 never tried: a random delay between snapshot
creation (db.scan) and the log write, so an early-snapshot step can log late."""
import asyncio, random, struct, tempfile
from slatedb.uniffi import DbBuilder, KeyRange, ObjectStore, PutOptions, Ttl, WriteOptions

K = lambda i: b"k\x00B" + struct.pack(">Q", i)
RNG = KeyRange(start=b"k\x00B", start_inclusive=True, end=b"k\x00C", end_inclusive=False)

async def step(db, i, log, jitter):
    await db.put_with_options(K(i), b"v", PutOptions(ttl=Ttl.NO_EXPIRY()), WriteOptions(await_durable=False))
    it = await db.scan(RNG)                     # snapshot taken HERE
    seen = 0
    while (await it.next()) is not None:
        seen += 1
    await asyncio.sleep(random.uniform(0, jitter))   # snapshot-to-log gap, the untried placement
    log.append(seen)

async def run(chained, n=40, jitter=0.05):
    random.seed(7)
    root = tempfile.mkdtemp(prefix="race-").lstrip("/")
    db = await DbBuilder(root + "/g0", ObjectStore.resolve("file:///")).build()
    log, pending = [], None
    tasks = []
    for i in range(n):                          # ascending arrival, same as the job
        if chained:
            prev = pending
            async def chained_step(i=i, prev=prev):
                if prev is not None:
                    try: await prev
                    except Exception: pass
                await step(db, i, log, jitter)
            pending = asyncio.ensure_future(chained_step())
            tasks.append(pending)
        else:
            tasks.append(asyncio.ensure_future(step(db, i, log, jitter)))
        await asyncio.sleep(0.002)              # arrivals trickle in, like a stream
    await asyncio.gather(*tasks)
    await db.shutdown()
    inversions = sum(1 for a, b in zip(log, log[1:]) if b < a)
    last_complete = log[-1] == n
    return inversions, last_complete, log[-6:]

for chained in (False, True):
    inv, complete, tail = asyncio.run(run(chained))
    label = "chain ON " if chained else "chain OFF"
    print(f"  {label}: {inv:3d} monotonicity inversions, last emission complete={complete}, tail={tail}")
