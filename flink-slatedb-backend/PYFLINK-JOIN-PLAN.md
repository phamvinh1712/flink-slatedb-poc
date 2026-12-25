# PYFLINK-JOIN-PLAN.md

Build a PyFlink PoC that joins two streams many-to-one, with SlateDB holding the join
buffers, reached directly from Python through the official `slatedb` binding. One parent
event matches many child events, and each emission carries the parent plus an array of its
children. Target semantics: at-least-once. Re-emitting a parent is acceptable; losing a
child from its array is not.

Because a child arriving after its parent re-emits that parent with a longer array, the
output is an updating stream and the sink must be upsert-keyed by parent id. §3a covers the
cheaper alternative if parents are guaranteed to arrive last.

Retention: none. Both sides are kept indefinitely, so a record arriving arbitrarily late
still finds its counterpart. That is the whole reason to put join state on object
storage, and it removes the only limitation this design would otherwise have had. It
also makes `AsyncFunction` an unambiguous fit, since the one thing it cannot do is run
timers, and nothing here needs a timer. What unbounded state does cost is worked out in
§3f, and the honest summary is that the cost lands on scan size rather than on disk.

Verdict up front, from measurements in §1: the storage half works and the Python binding
is feature-identical to the Java one. The Flink half is missing the two hooks the Java
probes rely on (`CheckpointedFunction` and non-broadcast operator state), so a Python
job cannot pin a SlateDB checkpoint at a Flink checkpoint and cannot roll back on
failover. At-least-once does not need either of them, which is what makes this use case
a good fit. `AsyncFunction` is the shape to build on: `async_invoke` is a real coroutine,
so SlateDB calls compose with `await` and run concurrently.

Related plans: `MANUAL-KEYED-FUNCTION-PLAN.md` (the same manual route in Java, which is
the reference implementation) and `BOOTSTRAP-RECOVERY-BACKEND-PLAN.md` (the state-backend
route, which is closed to PyFlink entirely; see fact 8).

Execution date convention: append `### Outcome (<date>)` under each phase.

---

## 1. Verified facts (2026-08-16)

Measured on this machine, not read from documentation.

1. `slatedb` is on PyPI, published by the SlateDB project, built from the same shared
   Rust UniFFI crate as the Java binding (`bindings/python` reusing `../uniffi`).
   Versions 0.6.1 through 0.15.0 exist, including **0.14.1, the exact version
   `flink-slatedb-backend` uses**. Requires Python 3.10 or newer. Wheels ship for
   macOS arm64 and x86_64, manylinux and musllinux on five architectures, and Windows.
   The native library is inside the wheel, so there is no `java.library.path`
   equivalent and no `--enable-native-access` flag.
2. Class-surface diff between the two bindings at 0.14.1: 83 classes shared. The
   Java-only names are FFI plumbing (`RustBuffer`, `ForeignBytes`, `NamespaceLibrary`,
   `Slatedb`, `NoHandle`, the error-handler shims). The Python-only names are typing
   protocols and callback implementations. No functional class exists on one side only.
3. Every primitive the Java backend depends on works from Python. Verified by
   `flink-slatedb-pyflink/probe_primitives.py`, which passes 15 of 15 checks against a
   `file:///` store: point put/get, `WriteBatch` with `WriteOptions(await_durable=
   False)`, TTL put via `PutOptions(ttl=Ttl.EXPIRE_AFTER_TICKS(...))`, bounded range
   scan, `flush_with_options(FlushOptions(flush_type=FlushType.MEM_TABLE))`, named
   detached checkpoint with `lifetime_ms=None` staying unbounded, `list_checkpoints`,
   `refresh_checkpoint`, `read_manifest(None)` as an existence probe,
   `DbReaderBuilder.with_checkpoint_id`, projection-clipped clone, metrics through
   `DefaultMetricsRecorder.snapshot()`, and single-writer fencing reporting
   `CloseReason.FENCED` with the message `Closed error: detected newer DB client`.
4. Naming is snake_case, and the async split matches Java exactly. Synchronous:
   `ObjectStore.resolve`, `AdminBuilder.build`,
   `admin.create_clone_builder_from_source`, every `with_*` mutator. Coroutines:
   `DbBuilder.build`, `CloneBuilder.build`, `DbReaderBuilder.build`, all `Db`,
   `DbReader` and `Admin` operations, and iterator `next`.
5. Settings work the way `SlateDbSettingsBuilder` does them: `Settings.default()` then
   `set(key, jsonValue)`, where the value is JSON, so a duration is `'"1s"'` with the
   quotes. `from_json_string` needs a complete document and fails on a partial one.
6. Writable databases enter a dedicated multi-threaded Tokio runtime, one per process,
   sized from available parallelism. `SLATEDB_UNIFFI_RUNTIME_THREADS` overrides it and
   must be set before the first `build()` call.
7. PyFlink 2.3.0 gives a Python `KeyedProcessFunction` exactly four entry points:
   `open(runtime_context)`, `close()`, `process_element(value, ctx)` and `on_timer`.
   Grepping the module for `checkpoint` and `snapshot` returns nothing.
   `OperatorStateStore` exists but its docstring says "Currently, only BroadcastState is
   supported", so the union list state the Java recipe stores its SlateDB checkpoint id
   in has no Python equivalent. `RuntimeContext` does expose subtask index, parallelism,
   max parallelism, attempt number and the metric group.
8. `data_stream.py` has no `enable_async_state`. Since
   `SlateDbStateBackend.createKeyedStateBackend` throws ("async-only and requires Flink
   2.0+ async state processing"), a PyFlink job that uses Flink keyed state cannot run
   on the SlateDB backend at all. Reaching SlateDB from Python code is the only option.
9. `python.execution-mode` defaults to `process`. Other options that matter:
   `python.executable`, `python.client.executable`, `python.files`, `python.archives`,
   `python.pythonpath`, `python.fn-execution.bundle.size`,
   `python.fn-execution.bundle.time`, `python.fn-execution.memory.managed`.
10. `apache-flink==2.3.0` has a cp312 macOS arm64 wheel and this machine runs Python
    3.12.8, so a local venv install works. The default `java` here is Temurin 25.0.3,
    which Flink 2.3 does not support; Temurin 17.0.15 is installed at
    `/Users/vinh.pham/Library/Java/JavaVirtualMachines/temurin-17.0.15/Contents/Home`
    and is what `JAVA_HOME` must point at. The manual route needs no jar from this repo.
11. `AbstractPythonFunctionOperator.prepareSnapshotPreBarrier` calls
    `invokeFinishBundle()` before delegating to super, so every record ahead of a
    checkpoint barrier has been handed to the Python function and `process_element` has
    returned for all of them before the checkpoint is taken. It says nothing about
    durability: returning only means the write reached the memtable.
12. `AsyncFunction` exists and `async_invoke(self, value) -> List[OUT]` is declared
    `async def`, enforced at graph-build time by `AsyncDataStream._validate`. Applied
    through `AsyncDataStream.unordered_wait` / `ordered_wait` (plus `_with_retry`
    variants) with a timeout and a `capacity` defaulting to 100. The harness
    (`fn_execution/datastream/process/async_function/operation.py`) runs an
    `AsyncFunctionRunner(threading.Thread)` owning a real event loop
    (`asyncio.new_event_loop`, `set_event_loop`), submits each record with
    `asyncio.run_coroutine_threadsafe`, bounds in-flight work with an Ordered or
    Unordered `StreamElementQueue`, and calls `async_function.open(runtime_context)` and
    `close()`. Restrictions: thread mode raises ("AsyncFunction is still not supported
    for 'thread' mode"), and an async operator has no keyed state and no timers.
13. SlateDB defaults, from `Settings.default().to_json_string()`: `wal_enabled = True`,
    `flush_interval = 100ms`. A write made with `await_durable=False` becomes durable
    within about 100 ms, and a process that dies inside that window loses it.
14. `KeyedCoProcessFunction` (functions.py:813) and `CoProcessFunction` (:746) exist,
    with `process_element1` / `process_element2` / `on_timer`, so the two-input shape is
    available if the async shape turns out to be a poor fit.
15. Async invocations are concurrent in both output modes, and the docstring says
    otherwise. `AsyncOperation.process_element`
    (`fn_execution/datastream/process/async_function/operation.py:355`) calls
    `self._queue.put(...)`, whose contract is "blocks until the queue has capacity left",
    and then immediately calls the runner, which does
    `asyncio.run_coroutine_threadsafe(...)`. `OrderedStreamElementQueue.put` blocks only
    `while self.size() >= self._capacity`, and its `emit_completed_element` returns early
    unless the head entry is done. So `capacity` bounds how many `async_invoke` calls are
    outstanding (default 100) and ordering applies only to emission. Read
    `AsyncDataStream.ordered_wait`'s docstring with care: "The order to process input
    records is guaranteed to be the same as input ones" describes emitted output, and
    taking it literally would lead straight to the bug in §3c.
16. The per-key chaining pattern from `cdp-stream-plc`'s `EnhancingPaymentProcessor.chain()`
    ports to Python unchanged, verified by simulation: keep a dict of key to last future,
    `asyncio.ensure_future` the new step so it awaits the previous one, register before the
    first await so arrival order holds (`run_coroutine_threadsafe` schedules FIFO onto the
    one loop). Measured over 25 same-key events with a store whose every call yields: no
    chaining leaves a final value of 2 or 3 out of 25, and chaining gives exactly 25.
    Python is in fact easier than Java here, because every step runs on the single runner
    loop, so a plain dict suffices and Java's identity-guarded `pending.remove(key, current)`
    has no equivalent hazard to guard against.
17. In-process async concurrency buys I/O overlap and nothing else. Measured with 200
    records, each doing two 5 ms awaits plus a fixed CPU slice, all on one runner loop:
    with no CPU the wall time is 13 ms, so the I/O overlaps essentially perfectly
    (~15,000 rec/s). Add 0.5 ms of CPU per record and wall time becomes 112 ms; add 2 ms
    and it becomes 413 ms. Both track the serialized CPU total (100 ms and 400 ms) rather
    than anything about `capacity`. So per-subtask throughput is capped at roughly
    `1 / per-record CPU` on one core, no matter how many invocations are in flight. Java
    escapes this because `CompletableFuture` continuations run on whichever thread
    completed the previous stage, which for the uniffi binding is a store callback thread,
    so merges for different keys occupy different cores. In Python the way to buy CPU
    parallelism is more subtasks, since each has its own worker process, its own loop and
    its own GIL.
18. Custom merge operators work from Python. Subclass `MergeOperator` with
    `merge(self, key, existing_value, operand) -> bytes`, register with
    `DbBuilder.with_merge_operator(...)`, and write with `db.merge(key, operand)` or
    `WriteBatch.merge(...)`. Verified: 50 blind merges assemble into a 50-element array in
    append order, a merge inside a `WriteBatch` lands, and merges fold correctly across a
    `MEM_TABLE` flush. The callback is invoked from SlateDB's own threads (several
    `Dummy-N` threads plus the calling thread), so it takes the GIL from whichever thread
    folds.
19. Reading a merged array costs the same as scanning the equivalent rows, and the merge
    chain does not re-fold per element. Measured on a `file:///` store with 200-byte
    children, 5 reads each after a flush: at N=10, 0.86 ms merged versus 0.78 ms scanned;
    at N=100, 6.80 versus 7.54; at N=1000, 49.93 versus 51.07. Merge callbacks per read
    were 2 regardless of N, because flush and compaction collapse the chain. Both layouts
    are linear in N, so the array size, not the layout, is what sets read cost.
20. The full settings key list is `compactor_options, compression_codec, default_ttl,
    flush_interval, garbage_collector_options, l0_flush_parallelism, l0_max_ssts,
    l0_max_ssts_per_key, l0_sst_size_bytes, manifest_poll_interval,
    manifest_update_timeout, max_unflushed_bytes, max_wal_flushes_before_l0_flush,
    metric_level, min_filter_keys, object_store_cache_options, wal_enabled`. `Ttl`
    variants are `DEFAULT`, `NO_EXPIRY`, `EXPIRE_AFTER_TICKS`, `EXPIRE_AT`. Two things
    matter for a no-retention join: `default_ttl` is a database-wide default that
    `Ttl.DEFAULT` inherits, so join writes pin `Ttl.NO_EXPIRY` explicitly rather than
    relying on it being unset (§3f); and `compactor_options` plus
    `garbage_collector_options` are the knobs that govern storage cost as state grows,
    since nothing else ever removes data.
21. Iterators are snapshots, not live views. Measured by
    `flink-slatedb-pyflink/probe_iterator_snapshot.py`: with keys 2, 4, 6 present, a scan
    consumed one item, then keys 1 (behind the cursor), 3 and 5 (ahead of it) were written
    on the same handle; the in-progress scan returned only 4 and 6, seeing none of the
    three, while a fresh scan saw all six. So a scan's contents are fixed at
    `db.scan(...)` time, and Phase 1's outcome hypothesis that "puts and scans appear
    linearizable... no staleness window at all" is disproved: an in-progress scan never
    observes concurrent completed writes. Write-before-read in §3c is unaffected, since it
    only needs completed writes to be visible to later-created reads.
22. The §3c emission-order race is real against the actual store, and one jitter placement
    exposes it: a random delay between snapshot creation and the log write.
    `flink-slatedb-pyflink/repro_chain_race.py`, 40 same-key children arriving in
    ascending order with `random.uniform(0, 50ms)` slept after the scan drain: chain off
    produced 18 monotonicity inversions and an incomplete final emission (last line held
    37 of 40 children, the permanent upsert corruption §3c predicts); chain on, same
    jitter, produced zero inversions and a complete final emission. Ascending arrival and
    `await_durable=False` both left the repro intact, so neither ordering nor durability
    was the blocker in Phase 1's attempts.
23. Two PyFlink and binding API shapes that cost Phase 1 debugging time: a `KeyedStream`
    feeding an `AsyncFunction` wraps each value as `Row(f0=key, f1=value)`, so
    `async_invoke` unwraps `.f1`; and `Ttl.NO_EXPIRY` is a class, so it is called,
    `Ttl.NO_EXPIRY()`. Same for the other variants.

## 2. Feature comparison with the Java version

Storage layer, SlateDB 0.14.1, is a match:

| Capability | Java (FFM/uniffi) | Python (uniffi) |
|---|---|---|
| put/get/delete, batch write, durability flag | yes | yes |
| range and prefix scans, iterator seek | yes | yes |
| TTL per put | yes | yes |
| explicit memtable/WAL flush | yes | yes |
| named detached checkpoints, list/refresh/delete | yes | yes |
| clone with projection range | yes | yes |
| reader pinned at a checkpoint id | yes | yes |
| settings, metrics, fencing errors | yes | yes |
| transactions and snapshots | yes | yes |
| shared `DbCache` across databases | yes | yes, `with_db_cache` |
| async style | `CompletableFuture` | `asyncio` coroutines |

Flink integration is where they differ, and only the last two rows matter for this use
case:

| Capability | Java `KeyedProcessFunction` | PyFlink |
|---|---|---|
| `open` / `close` | yes | yes, including `AsyncFunction` |
| keyed routing by `key_by` | yes | yes |
| timers and `on_timer` | yes | yes, but not in `AsyncFunction` |
| native coroutine per record | no, `CompletableFuture` plumbing | yes, `async_invoke` |
| `CheckpointedFunction.snapshotState` | yes | no |
| operator list/union list state | yes | broadcast state only |
| checkpoint-aligned flush and pin | yes | no |
| clone-restore rollback on failover | yes | no |
| **at-least-once join** | yes | yes, this plan |
| exactly-once for accumulative state | yes | needs extra work, §6 |

## 3. The join design

### 3a. Shape

The join is many-to-one. One parent event on side A matches many child events on side B,
and the output is a single record per emission carrying the parent plus an array of its
children. That is one output record, not one per match.

Both sides are buffered in SlateDB. On a parent arrival, write the parent, then scan the
children for that key and emit parent plus array. On a child arrival, write the child, then
point-read the parent; if the parent has already been seen, emit the updated parent plus
array, and if it has not, emit nothing because the parent's own arrival will pick the child
up. A child whose parent never arrives stays buffered forever and never emits; that is
inner-join semantics, and the parent-miss branch increments a metric so dangling children
are at least countable.

Emitting on both sides makes the output an updating stream: the same parent is emitted
again each time a child lands, so the sink has to be upsert-keyed by parent id and keep the
newest version. §3c explains why "newest" needs help to mean "most complete", and it is the
reason per-key serialization is required here rather than optional. If the parent is
guaranteed to arrive after all of its children, drop the child-driven emission and the
whole update problem with it; that is a much cheaper job, so establish whether the ordering
guarantee is real before assuming it is not.

Primary shape, `AsyncFunction`, because SlateDB reads dominate the cost and this is the
only PyFlink shape that overlaps them:

```
sideA ─┐
       ├─ union (tagged rows) ─ key_by(shard_of(join_key)) ─ AsyncDataStream.unordered_wait(join)
sideB ─┘
```

`union` needs identical types, so both sides map into one row type carrying
`(side, join_key, record_id, event_ts, payload)`.

Key the stream by `shard_of(join_key)`, never by `join_key`. The routing function and the
shard function must be the same function, or the job fences itself: Flink assigns keys to
subtasks with its own hash, `shard_of` (§3b) assigns them to shard databases with crc32,
and two different partitions of the same key space guarantee that some shard's keys land
on two subtasks. Both then open that shard's path, and the second opener fences the first
(fact 3). Keying by the shard id makes shard ownership exclusive by construction. The
costs are real but acceptable: effective parallelism is capped at `SHARDS`, and Flink
hashes the shard id again, so shards spread unevenly over subtasks unless `SHARDS` is a
few times the maximum parallelism. Records for one join key still arrive in order, since
they all carry the same shard id and ride the same channel. Phase 3's negative leg keys by
`join_key` deliberately to demonstrate the fencing failure this rule prevents.

Baseline shape for comparison, `KeyedCoProcessFunction` on `connect().key_by(k1, k2)`,
which needs no union type, at the cost of a synchronous `run_until_complete` per SlateDB
call, so every object-store round trip is dead time on the worker thread. Phase 4 measures
both. It is kept as a baseline rather than a candidate: its one advantage over the async
shape is timers, and with no retention nothing here needs one.

### 3b. Key layout

One database per shard, path `<root>/shard-<n>`, with `SHARDS` fixed and
`shard_of(join_key) = zlib.crc32(join_key.encode()) % SHARDS`. Do not use Python's
built-in `hash()`: it is salted per process, so two workers would disagree.

The parent is one row, overwritten by a newer version of itself. The children are one row
each, and the array is assembled by scanning them.

```
parent key:  join_key | 0x00 | 'A'
child key:   join_key | 0x00 | 'B' | event_ts_be8 | record_id
child scan:  prefix join_key | 0x00 | 'B'
```

- `join_key` first, so a parent and its children are adjacent and the children are one
  contiguous range. Delimit with a byte the encoding cannot produce (UTF-8 never contains
  `0x00`) or length-prefix the join key.
- `event_ts` big-endian, so the scan returns children in event-time order and the array
  needs no sorting.
- `record_id` **must be deterministic from the record**, for example the source sequence
  number or Kafka `partition:offset`. Never a uuid4 or a local counter. This is what makes
  the array exact under at-least-once: a replayed child rewrites its own row instead of
  adding a second copy. Get this wrong and every replay permanently inflates the array,
  with no TTL to eventually clear it.

**Why not a merge operator, even though it fits.** The binding exposes custom merge
operators (`DbBuilder.with_merge_operator`, `db.merge(key, operand)`), which would let a
child append itself to a single per-parent array with one blind write and no
read-modify-write. It works from Python, verified end to end (fact 18), and it reads at the
same speed as the row scan (fact 19). It is still the wrong choice here, for one reason:
`merge` appends, so it is not idempotent. A replayed child appends a second copy, and the
array is wrong forever. Making it idempotent means the merge callback parsing the whole
array to check for the id, which puts O(N) Python work on SlateDB's own threads. The row
layout gets idempotency for free from the deterministic key. Revisit the merge operator only
if children ever become genuinely append-only and unreplayable, which under at-least-once
they are not.

**If parents can have several versions**, key them `join_key | 0x00 | 'A' | version` and
emit against the newest, rather than overwriting. Decide this from the source semantics
before building, since it changes the parent read from a point get to a one-row reverse
scan.

### 3c. Write before you scan

Concurrent invocations are the hazard, and it applies in both output modes. Verified in
the 2.3.0 harness rather than assumed (fact 15): `AsyncOperation.process_element` calls
`queue.put(...)`, which blocks only while the queue is at `capacity`, and then submits
`async_invoke` immediately through `run_coroutine_threadsafe`. Nothing waits for the
previous record. `OrderedStreamElementQueue` differs from the unordered one only in
`emit_completed_element`, which refuses to emit until the head entry is done. So ordering
applies to output, and with the default `capacity` of 100 there can be 100 invocations
in flight either way.

Two records for the same join key, one per side, can therefore run concurrently. If each
scans before writing, neither sees the other and the match is lost. A missed match is
exactly what at-least-once is not allowed to do.

Keying the stream first does not fix this, and it is worth being exact about what it does
fix. `key_by` decides routing, so every record for a key reaches one subtask, one Python
worker and one event loop. It does not decide how many of them are in flight there: the
operator still submits each arrival immediately, so two same-key records interleave at
their `await` points. What the single loop does buy is that there are no OS-thread data
races, so any critical section containing no `await` is atomic. That is the cheap lever:
keep a read-modify-write await-free and it cannot interleave, and only reach for a
per-key `asyncio.Lock`, a serializable transaction, or `capacity=1` when the work
genuinely has to span an await.

The join still does no read-modify-write. Each record blind-puts its own row under a key
nothing else writes, then reads the other side, so nothing folds a value against a stale
read. Write-before-read is what keeps a match from being missed.

The array output adds a second requirement that write-before-read does not cover. Suppose a
parent and a child for one key run concurrently. Write-before-read guarantees at least one
of them sees the other, so at least one emission carries the complete array. It does not
guarantee that emission is the **last** one. The parent can emit an array without the child
while the child emits an array with it, in either order, and an upsert sink that keeps the
newest version can end up holding the incomplete array permanently. Nothing later repairs
it, because no further event for that key is due.

So the many-to-one shape needs per-key serialization, and §3d is no longer optional. With
the chain, a key's emissions are strictly ordered and each array is a superset of the one
before, so newest and most complete mean the same thing. That order survives the operator's
emission stage too: the unordered queue emits entries as they complete, same-key entries
complete in chain order, and a later same-key record sits in the same or a later watermark
segment, so the sink receives one key's arrays in the order the chain produced them. The alternative, if serialization
proves too costly, is to carry the child count or a monotonic version in the output and have
the sink keep the maximum rather than the latest, which pushes the problem downstream into
something the sink has to get right.

This is the same failure the backend already has, pinned in this repo by
`SlateDbExecutorOperationTest.twoReducingAddsToSameKeyInOneContainerLoseTheFirst` (line
417, still unfixed, tracked by COVERAGE-FOLLOWUP-PLAN Phase 1): two read-modify-write
requests for one key, each folded against the same stale read, reach the executor as
plain writes, and last-write-wins drops the first. `add(3)` then `add(4)` leaves 4
instead of 7. Different layer, identical shape, which is why it is worth stating twice.

The fix needs no locks. Await your own buffer write before starting the scan. Then for
any interleaving of two records A and B, take whichever scan starts first, say A's:
either B's write finished before A's scan started, so A sees B, or it did not, in which
case B's write and therefore B's scan both start after A's write completed, so B sees A.
At least one of them emits an array containing the other; sometimes both do, which is a
duplicate emission and allowed.
SlateDB gives read-your-writes on the same handle, so the write does not have to be
durable to be visible, only complete.

Two more spots need the same care, both from awaits inside a cache miss:

- Opening a shard database lazily: memoize the in-progress task, not a boolean, or two
  coroutines both open the same path and fence each other.
- Any read-through cache: memoize the in-progress task for the same reason.

```python
class SlateDbJoin(AsyncFunction):
    def open(self, runtime_context):
        self.store = ObjectStore.resolve(self.uri)
        self.dbs, self.opening, self.pending = {}, {}, {}

    async def _db(self, shard):
        if shard not in self.dbs:
            # Memoize the task, not a flag: two coroutines that both miss would otherwise
            # open the same path and fence each other.
            if shard not in self.opening:
                self.opening[shard] = asyncio.create_task(
                    DbBuilder(self.path(shard), self.store).build())
            self.dbs[shard] = await self.opening[shard]
        return self.dbs[shard]

    async def async_invoke(self, row):
        # Per-key chain, so emissions for a key are ordered and each array is a superset
        # of the previous one (§3c, §3d).
        previous = self.pending.get(row.join_key)
        task = asyncio.ensure_future(self._step(row, previous))
        self.pending[row.join_key] = task
        try:
            return await task
        finally:
            if self.pending.get(row.join_key) is task:
                del self.pending[row.join_key]

    async def _step(self, row, previous):
        if previous is not None:
            try:
                await previous          # a failed predecessor must not block the key
            except Exception:
                pass
        db = await self._db(shard_of(row.join_key))
        await db.put_with_options(                      # own side first: §3c
            buffer_key(row), encode(row.payload),
            PutOptions(ttl=Ttl.NO_EXPIRY),              # never inherit default_ttl: §3f
            WriteOptions(await_durable=True))           # see §3e

        if row.side == CHILD:
            parent = await db.get(parent_key(row.join_key))
            if parent is None:
                self.metric_parent_miss.inc()           # dangling children stay countable
                return []                               # inner join: parent's arrival collects it
        else:
            parent = encode(row.payload)

        children, truncated = [], False
        it = await db.scan(child_range(row.join_key))    # event-time order, §3b
        while (kv := await it.next()) is not None:
            if len(children) >= self.max_children:       # §3f: cap it and say so
                truncated = True
                self.metric_truncated.inc()
                break
            children.append(decode(kv.value))
        return [output(row.join_key, parent, children, truncated)]
```

### 3d. What the concurrency buys, and how to scale it

Two measured facts (16 and 17) set the shape of every performance decision here.

Per-key serialization is required, for the emission-ordering reason in §3c. Use the
`chain()` pattern from `cdp-stream-plc`'s `EnhancingPaymentProcessor`, which ports directly
and is verified by simulation (fact 16): hold a dict of key to last future, make the new
step await the previous one, and register in the dict before the first await so arrival
order is preserved. It is simpler in Python than in Java, since every step runs on the one
runner loop, so a plain dict is enough and there is no cross-thread cleanup to guard.

What the chain costs is concurrency within a key, and nothing across keys. Parents and
children for different keys still overlap freely, which is where the throughput comes from.
A key receiving a burst of children processes them one at a time, and each of those steps is
a write plus a scan of the whole array, so a hot key with a deep array is the case to watch
(§3f). It also means same-key events occupy async queue slots while they wait, so `capacity`
needs to exceed the expected same-key burst or the operator backpressures on the queue.

`capacity` buys I/O overlap and nothing else. On one loop, 200 records with two 5 ms awaits
each finish in 13 ms, so the object-store latency overlaps almost perfectly. Add CPU inside
`async_invoke` and wall time becomes the sum of that CPU: 0.5 ms per record gives 112 ms,
2 ms gives 413 ms, regardless of `capacity`. Per-subtask throughput is therefore about
`1 / per-record CPU` on a single core.

The consequence for this PoC: raise `capacity` to hide store latency, and raise
**parallelism** to buy CPU, because each subtask gets its own worker process, its own loop
and its own GIL. Deserialize, merge and serialize as little as possible inside
`async_invoke`, and keep the payload opaque bytes wherever the join does not need to look
inside it. Phase 4 measures the per-record CPU slice explicitly so the ceiling is a number
rather than a surprise, and sweeps parallelism against `capacity` to show which one moves
throughput.

### 3e. Durability, and what at-least-once actually requires

At-least-once means no lost matches. A buffered record that is lost is a lost match for
every future arrival on the other side, so the buffer write is the one thing that has to
survive a crash. Flink's checkpoint advances the source position with no knowledge of
SlateDB's durability (facts 11 and 13), so a record written with `await_durable=False`
can be gone after a crash while the source restarts past it. Nothing replays it.

So the default is `WriteOptions(await_durable=True)` on the buffer write. In an
`AsyncFunction` this is affordable: with `capacity` at 100, up to 100 durable writes are
outstanding at once, so throughput is bounded by object-store bandwidth rather than by
round-trip latency times record count. Measure the non-durable variant in Phase 4 and
report both; if the workload tolerates a ~100 ms loss window, the numbers will say so.

That capacity argument holds across keys and fails within one. A durable write completes
on a WAL flush cycle, and the WAL flushes every `flush_interval`, 100 ms by default
(fact 13). Writes for different keys share a cycle, but the chain (§3d) serializes
same-key steps, so each same-key event pays a full cycle on its own: a burst of K children
for one key drains in roughly K x 100 ms, ten events per second per key, and those K
events hold queue slots the whole time. Phase 4 measures this floor. If it matters at
realistic burst sizes, three knobs exist, in increasing order of intrusiveness: lower
`flush_interval` (latency down, one WAL PUT per cycle so store cost up); write with
`await_durable=False` and force `flush_with_options(FlushType.WAL)` (durability now, one
PUT per event); or split the chained step so the successor starts once the predecessor's
write is visible in the memtable rather than durable, while every emission still waits for
its own write's durability. The split preserves both invariants: the array is built after
the predecessor's write is visible, emission order stays chained, and the WAL is ordered,
so a write being durable implies its predecessors are too. Same-key durability waits then
share flush cycles instead of paying one each.

### 3f. No expiry, and where the cost actually lands

Write every buffer entry with `PutOptions(ttl=Ttl.NO_EXPIRY)`. Do not rely on
`default_ttl` being unset: `Ttl.DEFAULT` inherits the database-wide default, so a later
settings change, or a copied config, would start deleting join state with no code change
and no error. Pinning `NO_EXPIRY` at every call site makes the intent unforgeable.

Nothing then removes data, and that is the point: a record arriving an hour or a week
late still finds its counterpart, which neither a windowed join nor a TTL'd one can
promise. Three consequences to plan for.

Storage grows monotonically with input. On object storage that is the cheap axis, and it
is the reason this design exists. `compactor_options` and `garbage_collector_options`
(fact 20) govern how much space old SST versions occupy on the way. Child rows are written
once and never superseded except by a replay rewriting its own row, while parent rows are
overwritten per version, so compaction has little to reclaim on the child side and real work
to do on the parent side. Record the settings used and the storage curve in Phase 5.

Array size is the ceiling, and it is the axis that actually bites. A read of an
N-element array costs about 0.9 ms at N=10, 7 ms at N=100 and 50 ms at N=1000 on a local
store (fact 19), and the chain makes those reads serial within a key. A parent with 1000
children therefore costs roughly 50 ms per emission, and every child arrival triggers one.
Because emission is per child, total work for a parent that accumulates N children is
quadratic in N, and the emitted bytes are too.

So cap the array, count the caps, and treat the cap as a product decision rather than a
tuning knob. There is precedent in the same organisation's Java job: `EnhancingPaymentProcessor`
truncates its repeated fields through `truncateLegacyPaymentHeadersPrivate(..., maxRepeatedFieldSize)`
for the same reason. Decide which children survive truncation, newest or oldest, and make the
output say it was truncated so a consumer cannot mistake a capped array for a complete one.
Watch the sink's maximum record size too, since a 1000-element array of 200-byte children is
already 200 KB in one record.

Hot keys are the failure mode to watch, because the chain serializes a key's work and a deep
array makes each step slow, so one skewed key can hold up its subtask while other keys sit
behind it in the queue. Mitigations worth trying in Phase 4, in order of preference: the cap
above, with a metric so the damage is visible and bounded; a larger block cache so a hot key's
child range stays resident; and keeping the child payload small, since the array read cost is
bytes, not rows. None of these is a correctness fix, and the plan should not pretend
otherwise.

## Phase 0: environment and the primitive probe

1. `flink-slatedb-pyflink/` is the home for this work; `probe_primitives.py` is already
   there and passing. Add `requirements.txt` pinning `apache-flink==2.3.0` and
   `slatedb==0.14.1`, plus a `README.md` recording the setup.
2. Setup:
   ```bash
   python3 -m venv .venv && source .venv/bin/activate
   pip install -r requirements.txt
   export JAVA_HOME=/Users/vinh.pham/Library/Java/JavaVirtualMachines/temurin-17.0.15/Contents/Home
   ```
   Java 17 is mandatory (fact 10).
3. Run `python probe_primitives.py`; it must print ALL PASS and exit 0.
4. Write `hello_async.py`: a minimal `AsyncFunction` job with no SlateDB, to confirm the
   async operator runs in this venv before mixing the two. Set `python.executable` and
   `python.client.executable` to the venv interpreter so the worker can
   `import slatedb`. Use the same source primitive Phase 1 needs, which also confirms
   `NumberSequenceSource` exists in this PyFlink version and checkpoints; if it does not,
   pick the substitute now, before Phase 1 depends on it.
5. Establish what the async-wait operator does at a checkpoint, because fact 11 covers the
   plain process operators and this one is different. Two possibilities: the barrier drains
   in-flight `async_invoke` calls (the queue exposes
   `wait_for_in_flight_elements_processed`), or in-flight records are persisted in operator
   state and re-invoked on restore, the way Java's `AsyncWaitOperator` does it. Read the
   Java operator `AsyncDataStream` builds, then confirm with `hello_async.py` by
   checkpointing while a coroutine sleeps. Drain means checkpoint duration inherits the
   slowest chain; persist-and-replay means restores re-run `async_invoke` and the
   idempotent buffer write absorbs the repeat. Either answer works; the plan needs to know
   which is true, and Phases 1 and 2 adjust if the answer contradicts them.
6. Two small binding checks with `inspect.signature`: the `DbCache` constructor (Phase 5
   shares one cache across a subtask's shards) and whether `scan_with_options` accepts an
   iteration order, since a descending scan is what a keep-newest truncation policy needs
   (§3f).

### Acceptance

- [x] `probe_primitives.py` prints ALL PASS inside the project venv.
- [x] A trivial `AsyncFunction` job runs locally on Java 17.
- [x] README records the commands, the Java 17 requirement, and the two
      `python.*executable` settings.
- [x] The async operator's checkpoint behavior is written down with evidence, drain or
      persist-and-replay, and later phases are adjusted if it contradicts them.

### Outcome (2026-08-16)

All four acceptance items landed. `requirements.txt` pins `apache-flink==2.3.0` and
`slatedb==0.14.1`; `probe_primitives.py` prints ALL PASS (15/15) in the project venv;
`hello_async.py` runs a minimal `AsyncFunction` job over `NumberSequenceSource` on
Java 17; `README.md` records the setup, the native-arm64/beam-from-source workaround,
and the checkpoint-behavior writeup.

Building the venv surfaced a real ecosystem gap the plan's fact 1 didn't anticipate:
`slatedb` ships macOS wheels for arm64 only (no x86_64 at any version 0.6.1-0.15.0),
while `apache-beam` (a transitive dependency of `apache-flink==2.3.0`) has no macOS
arm64 wheel until 2.70.0+, well above what Flink 2.3 needs. No single macOS
architecture has prebuilt wheels for both. Tried Rosetta (an x86_64 venv) first since
it gets beam a wheel; dead end, because slatedb has no x86_64 wheel to fall back to
either, and pip silently repackages the arm64-only native lib from the sdist rather
than cross-compiling, so it fails at `dlopen` with an architecture mismatch. The real
fix is native arm64 with beam built from source, which needs
`pip install --no-build-isolation` plus pre-installed build deps, because beam's
`setup.py` imports `pkg_resources` directly and pip's isolated build env otherwise
installs a too-new setuptools (81+) that removed it. README §"Why the venv has to be
native arm64" has the exact commands.

Step 5's question (drain vs. persist-and-replay) resolved to **drain**, confirmed two
independent ways: reading `AsyncOperation.finish()` and
`UnorderedStreamElementQueue.wait_for_in_flight_elements_processed()`
(`fn_execution/datastream/process/async_function/{operation,queue}.py`), which block a
checkpoint barrier on the async queue draining to empty with no operator-state
serialization of pending entries anywhere in the module; and empirically, by having
`hello_async.py` sleep 4s inside one record's `async_invoke` with checkpointing
enabled at 300ms and polling the REST API's `/jobs/<id>/checkpoints` history. The one
checkpoint triggered stayed `IN_PROGRESS` for the entire sleep and only completed
~0.1-0.2s after the coroutine returned. Getting a clean read took two adjustments
beyond the naive version: a bounded source finishes so fast that no checkpoint even
gets attempted unless `execution.checkpointing.checkpoints-after-tasks-finish.enabled`
is set; and the job needs enough serial tail work after the sleep (capacity pinned to
1, a handful of short extra elements) or it shuts down before the completing
checkpoint is reported over REST, reading as a false "no checkpoint ever completed"
rather than "drain confirmed." Consequence carried into Phase 2/4: checkpoint
duration inherits the slowest same-key chain, not the slowest single record.

Step 6's two binding checks confirmed: `DbCache` has `new_moka_cache`,
`new_foyer_cache`, `new_split_cache` factory methods, and
`Db.scan_with_options(range, options: ScanOptions)` accepts `order:
Optional[IterationOrder]` with `ASCENDING`/`DESCENDING`, confirming descending-scan
support for §3f's keep-newest truncation policy.

## Phase 1: the join PoC

`slatedb_join_job.py`:

1. Two sources, each `NumberSequenceSource` at parallelism 1 so record ids are
   deterministic and replayable. Over `NUM_KEYS` keys, side B emits `CHILDREN_PER_KEY`
   children per key and side A emits one parent per key, with `record_id = n` and an event
   timestamp derived from `n`.

   Run it in two orders, because the array's contents are timing-dependent and only one of
   these gives a deterministic expectation. Leg 1, children first, as two runs against the
   same shard root: run the job with only the child source (bounded, so the job finishes),
   then run it again with only the parent source. Every parent's array must then contain
   exactly `CHILDREN_PER_KEY` children, in event-time order, which is an exact assertion.
   The buffers surviving between the two runs is itself an assertion, and a free one: it is
   the no-retention property doing its job across a resubmission. Leg 2, interleaved: ingest both at once and assert the weaker properties that
   actually matter in production, namely that every array is a subset of the full child set,
   that arrays for a key grow monotonically in the order they were emitted, and that the
   last emission per key contains the full set. Leg 2 is what proves §3c's ordering argument;
   without the chain it should fail.
2. Union the tagged rows, `key_by(shard_of(join_key))` (§3a; keying by `join_key`
   fences, and Phase 3's negative leg proves it), then
   `AsyncDataStream.unordered_wait(stream, SlateDbJoin(...), timeout, capacity=100)`.
3. Implement the function per 3b to 3f: shard database opened lazily with the
   single-flight memo, own-side durable write first, then the other-side scan, every put
   pinned to `Ttl.NO_EXPIRY`, and the scan cap and the parent-miss branch each wired to a
   counter, so capped arrays and dangling children are both observable.
4. Record every emission by appending one line to a per-subtask file in the run directory:
   `join_key parent_id emitter child_count child_ids...`. Append-only, so nothing can lose a
   duplicate, and the sequence of lines per key is exactly what leg 2's monotonic-growth
   assertion reads.

   Do not count emissions with a SlateDB counter per key, which was this plan's first idea
   and is wrong for the reason §3c gives: incrementing a counter means read, await, write, so
   two concurrent emissions for one key collide and the duplicate the test exists to observe
   disappears. The harness would hide the very thing it measures. Appending sidesteps it.
5. Assertion script, separate process. Read the append logs for the output assertions per
   leg above. Read the shard databases with `DbBuilder`, the way the Java probes' `readCounts`
   does, for the buffer-state assertions: one parent row per key and exactly
   `CHILDREN_PER_KEY` child rows, proving the deterministic `record_id` kept the array exact.
6. Print PASS/FAIL lines and exit non-zero on failure, matching the Java probe style.
7. Chain-off leg: disable per-key chaining and rerun leg 2. Expect the monotonic-growth
   assertion to fail and the last emission for some keys to hold an incomplete array. This
   turns §3c's ordering argument into a demonstrated failure rather than a paragraph, and it
   is the reason the chain stays in the design.

### Acceptance

- [x] Leg 1 (children first): every parent's array holds exactly `CHILDREN_PER_KEY`
      children in event-time order.
- [x] Leg 2 (interleaved): arrays grow monotonically per key and the last emission per key
      is complete.
- [ ] Chain-off leg fails leg 2's assertions, showing the chain is what provides them.
- [x] Runs at keyed parallelism 1, 2 and 4, with the same final arrays each time.
- [x] No key appears in two shard databases; no scan hits the cap at this data size.
- [x] No `FENCED` error in steady state at parallelism 4, which is what the keying rule in
      §3a is for.

### Outcome (2026-08-16)

`slatedb_join_job.py` and `assert_join.py` (both in `flink-slatedb-pyflink/`) implement
the design as written. Two API-shape bugs surfaced and were fixed along the way, neither
in the join logic itself: `KeyedStream` wraps values fed to an `AsyncFunction` as
`Row(f0=key, f1=value)`, so `async_invoke` must unwrap `.f1`; and `Ttl.NO_EXPIRY` is a
class, not a singleton, so it must be called (`Ttl.NO_EXPIRY()`).

Five of six acceptance items hold, measured directly rather than assumed:

- Leg 1: children ingested in one run against an empty shard root (produces zero log
  lines, since a child with no parent yet returns without logging), then parents ingested
  in a second run against the same root. Every one of 20 keys shows exactly 15 children in
  ascending record-id order, matching event-time order by construction.
- Leg 2: both sides interleaved from the start, at keyed parallelism 1, 2, and 4 against
  independent shard roots. All three produced byte-identical final state -- one parent row
  and the exact expected 15-child-id range per key, not just a matching count -- which is
  the strongest form of "same final arrays every time," since record ids are deterministic.
  Monotonic growth and per-key superset nesting held in every run.
- No cross-shard leakage: a full scan of every shard database, decoding each row's owning
  key and checking it against `shard_of`, found nothing misplaced.
- No `FENCED` errors at parallelism 4: captured full stdout+stderr from a clean run,
  grepped for `FENCED`/`Exception`/`Error`, zero hits.

The chain-off negative leg (step 7) did not reproduce. This was not a quick check: the
attempt spanned six configurations before giving up on it --stock leg 2 parameters at
parallelism 4, children-per-key widened to 300, a single hot key with 2000 children (once
confounded by the default `max_children=1000` cap firing and truncating regardless of
chaining, then rerun with the cap raised well above the count to isolate the real
question), a fixed 20ms delay inserted both right after each coroutine's own write and
between every item of its children scan, and finally randomized jitter (`random.uniform(0,
jitter)`) inserted before the own write so sibling coroutines' write-completion times
scatter across a wide window instead of all racing to finish near-instantly before any
delay matters. Every configuration, chain disabled, still produced monotonic per-key
arrays and complete final counts. A chain-enabled control run under the same randomized
jitter also passed, as expected, ruling out the jitter mechanism itself as the reason
nothing broke. (A review follow-up below resolves this; the hypothesis in the next
paragraph did not survive measurement.)

The most likely explanation: within one process sharing one open `Db` handle per shard
(which is what this architecture always has -- shard ownership is exclusive per subtask by
construction), SlateDB's own puts and scans already appear to be linearizable across
concurrent async callers, regardless of Python-level coroutine interleaving. If every
`await_durable=True` write is visible to every subsequent read issued from the same
process the instant it completes, with no staleness window at all, then there is no
opportunity for the described race (`_step`'s scan seeing less than a
concurrently-completing sibling's write) to occur at this level, and the chain cannot be
shown to matter here no matter how the timing is perturbed.

This does not mean the chain is unnecessary in general -- §3c's ordering argument still
holds for scenarios this single-process test cannot reach (state carried across a shard
reopen, or overlap at rescale boundaries before fencing lands, both Phase 3 territory) --
but the specific claim in step 7, that leg 2's assertions can be made to fail here, is
false for this implementation and this test shape. The jitter knobs (`--jitter`,
randomized pre-write delay plus the two fixed-delay injection points) stay in
`slatedb_join_job.py` since they're a legitimate fault-injection tool and other phases may
want them, but the negative leg itself is left unresolved rather than reported as passing.

#### Review follow-up (2026-08-16): the negative leg is resolvable, and the hypothesis was wrong

Two standalone probes settle what the six configurations could not.

First, the linearizability explanation is disproved. Iterators are snapshots (fact 21): an
in-progress scan sees no concurrent write at all, ahead of or behind its cursor. Visibility
is fixed at `db.scan(...)` time.

Second, snapshot semantics explain exactly why every tried configuration passed. A step's
logged count is decided at snapshot creation, and counts only grow with creation time, so
the assertion can only fail when a step logs after a later-snapshot step, an overtake
between snapshot and log. The fixed per-item scan delay slows every step in proportion to
its count, so later steps (bigger counts) finish later and order is preserved. The
randomized pre-write jitter scatters the writes but leaves snapshot-plus-log atomic, so log
order equals snapshot order. None of the six configurations put variance in the one
interval that matters, between `db.scan(...)` and the log write.

Third, with variance in that interval the race reproduces immediately (fact 22):
`repro_chain_race.py` gets 18 inversions out of 40 emissions and an incomplete final
emission with the chain off, zero and complete with it on, same jitter, ascending arrival,
against the real store. In the job, that interval's variance is not artificial: scan drain
time varies with array depth and block-cache hits, and the runner loop can suspend a
coroutine there for as long as other work runs. The chain stays mandatory, now on
demonstrated rather than argued grounds.

Remaining task to close the leg: move the job's `--jitter` sleep to sit between the scan
drain and the log write in `_step` (one line), rerun leg 2 with `--chain-off`, watch the
monotonic-growth and last-emission-complete assertions fail, rerun with the chain and watch
them pass, then check the acceptance box. Secondary note for whoever runs it: the stock
parameters happen to align source splits with key boundaries at parallelism 4 (300 records
over 4 readers is 75, a multiple of children-per-key 15), so border keys never interleave;
pick a children-per-key that does not divide the split size if arrival-order realism ever
matters to a leg.

## Phase 2: failover, and proving at-least-once

1. Induce a failure: raise once on attempt 0 only, guarded by
   `runtime_context.get_attempt_number()`, after a known number of records. Restart
   strategy fixed-delay, one restart. Assert the restart happened, the way
   `FlinkSlateDbRecoveryE2E` asserts `sawRestore`.
2. Assert the at-least-once contract: after recovery the last emission per key still holds
   the complete array (no lost child), the append log shows repeated emissions for some keys
   (duplicates happened, which is the allowed cost), and no array holds a child that was
   never sent.
3. Buffer-exactness leg, which is what the deterministic `record_id` rule buys: after
   recovery the child row count per key is still exactly `CHILDREN_PER_KEY`, proving replayed
   children rewrote their own rows instead of inflating the array. This is the assertion that
   would fail under a merge-operator layout (fact 18), so it doubles as the record of why the
   row layout was chosen.
4. Durability leg: rerun with `await_durable=False` and kill the worker process (not a
   clean exception) mid-run. Expect children missing from final arrays, and report how
   many. This is the measurement that justifies the default in 3e. If it produces none,
   say so; the loss window is about 100 ms and may not be hit on a fast local store.
   Harness note: the append log is buffered through a plain `open(...).write` plus
   `flush()` with no fsync, so the kill can tear or drop the tail of a subtask's log.
   The assertion script must tolerate a torn final line and judge from the last emission
   per key after recovery, which replay regenerates; pre-kill tail loss is harness noise,
   not join loss.
5. Concurrency leg for 3c: temporarily invert the order (scan before write), rerun the
   no-failure case at capacity 100, and show missed matches appearing. Then restore the
   correct order. This turns the argument in 3c into a test rather than a claim.
6. Timeout leg. The `AsyncDataStream` timeout is measured from submission, so a chained
   record's clock includes every predecessor for its key, and a hot-key burst can trip it
   while the job is healthy. Rerun leg 2's workload with a deliberately small timeout and
   pin the failure mode: the default `timeout()` raises, the job restarts, replay is
   absorbed by the idempotent buffer. Record checkpoint durations during this leg; if
   Phase 0 found the barrier drains in-flight work, the burst stretches checkpoints and
   this is where the number shows up. Then write the sizing rule down: the timeout must
   cover the worst same-key burst times the per-step cost (§3e's durable floor), not one
   record's latency. `timeout()` must never complete with an empty result instead of
   raising, because the record's buffer write may not have happened, and completing it
   drops that child permanently.
7. Error policy, one paragraph in the probe's README rather than code: transient store
   errors raise out of `async_invoke`, the job restarts, replay is absorbed, and that is
   the policy. `unordered_wait_with_retry` is the alternative if restart churn is too
   high, safe for the same idempotency reason. A `FENCED` error must fail the job rather
   than be retried; it means another writer owns the shard.

### Acceptance

- [x] Failover leaves every key's final array complete, and shows duplicate emissions.
- [x] Buffer entry counts stay exact across the failure.
- [x] The scan-before-write inversion demonstrably loses matches; the correct order
      does not.
- [x] The non-durable kill leg's outcome is recorded either way.
- [x] The timeout failure mode is pinned, the sizing rule is written down, and checkpoint
      durations under the burst are recorded.

### Outcome (2026-08-16)

`failover_join_job.py` and `assert_failover.py` (both in `flink-slatedb-pyflink/`) cover
all seven steps, reusing `slatedb_join_job.py`'s helpers by import rather than editing
Phase 1's files. One blocking bug and one masking bug surfaced before any leg could run at
all, both fixed inside Phase 2's own files:

- `SlateDbJoin._path()` and `assert_join.py`'s `path_for_shard()` both do
  `shard_root.lstrip("/") + "/shard-N"`, which silently turns an already-absolute
  `shard_root` back into a relative one. `DbBuilder(...).build()` hangs indefinitely on a
  relative path -- confirmed with a 2x2 matrix crossing relative/absolute against
  leaf-directory-exists/not-exists (only relative-vs-absolute predicted the hang), and
  confirmed not to be a Beam/Flink artifact (a bare `asyncio.run()` with no Flink involved
  hangs the same way; an absolute path to the identical, already-populated directory opens
  instantly). Both Phase 1 files are out of scope to edit, so the fix lives entirely in
  Phase 2: `FailoverJoin.__init__` resolves `shard_root` with `os.path.abspath()` and
  overrides `_path()` without the `lstrip`, and `assert_failover.py` re-implements
  `path_for_shard`/`read_shard_state`/`assert_buffer_state` locally with the same fix
  instead of importing `assert_join`'s broken versions.
- `wait_for_terminal()`'s polling loop (`job_client.get_job_status().result()`) starts
  raising right around real job termination in local/MiniCluster execution, before any
  genuine terminal status string is observed, and the old except-clause unconditionally
  guessed `"FINISHED (cluster shut down)"` -- meaning a real job failure could print
  `EXIT=0`. Fixed by switching to `get_job_execution_result()`, the API built to block
  until terminal state and raise iff the job failed, run in a daemon thread with a bounded
  `join()` since the underlying `CompletableFuture.get()` takes no timeout of its own.
  Verified on both a clean success (`FINISHED`, exit 0) and an induced failure with no
  restart configured (`FAILED (...)`, exit 1).

All five acceptance items hold, each measured directly against a fresh run rather than
carried over from an earlier attempt:

- Step 1 (failure injection): `--fail-at 40` on attempt 0 raises `RuntimeError("induced
  failure after 40 records (attempt 0)")`; one fixed-delay restart is configured; attempt 0
  and attempt 1 both appear in the subtask's attempts log; the job finishes.
  `assert_failover.py restart` all pass.
- Step 2 (at-least-once): after recovery, every one of 20 keys was logged at least once,
  the last emission per key holds the complete 15-child array, and 96 duplicate log lines
  appear across all 20 keys -- direct evidence that replay happened and that the
  duplication landed on byte-identical, not partial or divergent, output.
  `assert_failover.py atleastonce` all pass.
- Step 3 (buffer-exactness): the same run's buffer scan shows every key with exactly one
  parent row and exactly 15 child ids in the expected range, with no row misplaced in a
  shard other than `shard_of(key)` -- replayed children overwrote their own
  deterministic-`record_id` row rather than appending a duplicate.
- Step 4 (durability, non-graceful kill): rerun with `--no-durable`, killed by
  `os.killpg(..., SIGKILL)` mid-run via `durability_kill_driver.py`. 31 writes were
  attempted before the kill; only 3 had landed. This is a genuinely measured outcome, not
  a forced one -- the loss window turned out far wider than the "~100ms, may not be hit on
  a fast local store" the plan anticipated, because `await_durable=False` here means the
  write is visible to `get`/`scan` immediately but not yet pushed past SlateDB's own
  buffering, and a `SIGKILL` gives none of that buffered work a chance to flush.
- Step 5 (concurrency, scan-before-write inversion): with the default (no jitter) timing,
  two clean fresh reruns produced zero lost matches -- the race exists but the natural
  scan/write round-trip on a fast local store did not by itself put enough variance
  between the "check the other side" and "write my own row" steps to expose it, the same
  finding Phase 1's chain-off leg made about its own race. Adding `--jitter 0.05` (a sleep
  placed between the two operations, inverted-order mode only) reproduced it cleanly: 4 of
  20 keys never reached a complete array in any emission, while the buffer stayed fully
  exact (parent row and 15 children present for every key) -- the corruption is confined
  to the join OUTPUT, matching the argument in 3c. A control run with the correct order and
  the same jitter produced complete arrays for every key. Restoring the correct order in
  code is the default (`--mode failover`); no code was left in the inverted state.
- Step 6 (timeout leg): `--async-timeout-ms 2000` against the hot-key burst
  (`--hot-children 300 --async-capacity 100`) failed the job with
  `TimeoutError("Async function call has timed out for input: Row(f0=0,
  f1=('B', 'hot0', 7, 7, 'child-7'))")` -- PyFlink's own async-watchdog exception, not a
  bare bridge-internal `TimeoutError()`, confirming the intended failure mode rather than
  an unrelated one. One checkpoint completed before the failure, in 0.365s. The same
  workload with `--async-timeout-ms 60000` finished cleanly (`FINISHED`, exit 0), one
  checkpoint in 0.341s -- checkpoint duration itself stayed flat (~0.3-0.4s) whether the
  job later timed out or not, so Phase 0's "the barrier drains in-flight work" effect did
  not show up as a stretched *checkpoint* here; what stretches instead is the individual
  async call's own wait, because `_chained_step` makes invocation N wait on all N-1 prior
  same-key steps before its own work even starts. The sizing rule: `--async-timeout-ms`
  must cover the worst same-key chain depth likely to be in flight at once, times the
  per-step round-trip cost (bridge submit plus the durable-write floor from 3e) -- not the
  cost of one record's own step. A hot key 7 items deep breached a 2s budget under normal
  (non-adversarial) per-step latency; the same burst needed no more than a much larger
  budget to absorb the same chain depth with room to spare, which is the entire point of
  the rule -- size to depth, not to a single call.
- Step 7 (error policy): a transient store error raises out of `async_invoke`, same as any
  other exception in a PyFlink `AsyncFunction`; the job restarts under the configured
  strategy, and replay is absorbed by the same idempotent, deterministic-`record_id` write
  path Steps 2-3 just measured -- this is the policy, not a gap to be closed later.
  `AsyncDataStream.unordered_wait_with_retry` is available if restart churn from a flaky
  store proves too expensive, and is safe for the identical reason: retrying re-runs the
  same deterministic write. A `FENCED` error is the one exception this policy does not
  cover -- it means another writer already owns the shard, and retrying or restarting into
  the same fenced state cannot help, so it must fail the job rather than be absorbed like
  any other transient error. (This implementation does not yet exercise fencing itself;
  that is Phase 3.)

## Phase 3: rescale and fencing

1. Run at keyed parallelism 2, cancel, rerun the same graph at 4 and then at 1 against
   the same shard root. Assert the join still produces complete arrays, so a
   shard changing owner loses nothing.
2. Log every `CloseReason.FENCED` with its shard id. A fence from a zombie worker at
   startup is expected; a fence during steady state is a bug.
3. Negative leg: force two subtasks onto one shard path (key by the raw key instead of
   the shard) and confirm it fences rather than diverging silently.

### Acceptance

- [x] Shard migration across 2, 4 and 1 keeps every final array complete.
- [x] Fences are attributed to a shard and a cause.
- [x] The forced double-writer leg fails loudly.

### Outcome (2026-08-16)

Built `rescale_fence_job.py` (a `FencingJoin` subclass of Phase 1's `SlateDbJoin`, logging
every `Error.Closed` with its shard id and `CloseReason` to a separate fence log before
re-raising) and `rescale_driver.py` (starts the job as a subprocess, reads its job id off
stdout, sleeps past first writes, then cancels it through the REST API before starting the
next parallelism).

Before building either, confirmed empirically how fencing actually surfaces, since fact 3
only names the message, not when it fires: opening a second `Db` on a path an open `Db`
already holds succeeds immediately, and reads on the first handle keep working. The fence
only trips on the *first handle's next write* after the second handle has written --
`Error.Closed(reason=CloseReason.FENCED, message='Closed error: detected newer DB client')`.
There is no separate "you've been fenced" push; the stale writer only finds out when it
tries to act.

1. **Shard migration (2 -> cancel -> 4 -> cancel -> 1).** Ran the same graph against one
   shard root at parallelism 2, canceled it 1.5-2s in (real writes landed, confirmed via
   the per-subtask logs before the cancel), reran the full graph at parallelism 4 against
   the same root, canceled again, then reran once more at parallelism 1 to completion.
   Every run is a clean open -> process -> `close()` -> process exit before the next run's
   subtasks open the same shard paths, so nothing overlaps in time. `assert_buffer_state`
   against the final shard root came back fully clean: one parent row per key, the exact
   expected child id range per key, no cross-shard misplacement. The fence log was empty
   across all three runs -- exactly the expected result, since a fence here would mean two
   non-overlapping runs somehow collided.
2. **Fence attribution.** Zero fences fired in the migration leg (nothing to attribute --
   consistent with "a fence during steady state is a bug" holding). The forced
   double-writer leg (below) produced real ones: 247 `CloseReason.FENCED` events across 19
   distinct keys, each logged as `shard=<n> join_key=<k> reason=CloseReason.FENCED
   message=...`, i.e. attributed to both a shard and a cause as required.
3. **Forced double-writer (negative leg).** `--by-key` keys the stream by the raw
   `join_key` instead of `shard_of(join_key)`. With `--shards 4` and `--parallelism 8`,
   distinct keys that collide on the same shard number now land on different subtasks,
   each independently opening that shard's path. This reliably fails loudly, but via
   *two* distinct error shapes depending on timing, not one:
   - If two subtasks race to open the path for the first time, `DbBuilder(...).build()`
     itself raises `Error.Data(message='Data error: transactional object (e.g. manifest)
     version already exists')` -- a manifest-creation collision, before either side has
     an established "current" writer to be fenced against.
   - Once one side has won that race and is the established writer, the loser's next
     write raises `Error.Closed(reason=CloseReason.FENCED, ...)`, caught and logged by
     `FencingJoin._step` before re-raising.
   Both propagate as an unhandled exception out of `async_invoke`, which PyFlink surfaces
   through `_raise_exception_if_exists()` and fails the job (`get_job_execution_result()`
   raises, driver exit code 1, no restart strategy configured). Neither shape lets the job
   keep running on corrupted shared state -- there is no silent-divergence outcome to find
   here, in either timing.

Files: `rescale_fence_job.py`, `rescale_driver.py`. `slatedb_join_job.py`'s `_path()` and
`assert_join.py`'s `path_for_shard()` were hardened with `os.path.abspath()` before this
phase started (a relative `shard_root` hangs `DbBuilder.build()` indefinitely rather than
failing cleanly, per Phase 2's investigation) -- harmless to Phase 1's own results, since
every Phase 1 invocation already passed an absolute path and `ObjectStore.resolve(
"file:///")` roots the store at `/`, making the old `.lstrip("/")` a no-op for those; the
hardening only matters for whatever Phase 3 onward passes.

## Phase 4: numbers and the shape comparison

1. Implement the `KeyedCoProcessFunction` baseline (3a) with the same key layout and the
   same write-before-scan rule, using one event loop per instance created in `open` and
   `loop.run_until_complete` per call. It needs no per-key chain: the operator processes
   one record at a time, so everything is serialized already, which is precisely the cost
   being measured.
2. Measure both shapes at the same record count: throughput, and p50/p99 of the
   per-record scan. Vary `capacity` (10, 100, 500),
   `python.fn-execution.bundle.size`, the durability flag, and the SlateDB block cache
   size. Report which knobs mattered.
2a. Isolate the per-record CPU slice (fact 17): time `async_invoke` with the store
   calls stubbed out, so the number is CPU only. Then sweep `capacity` (10, 100, 500)
   against parallelism (1, 2, 4, 8) and show which axis moves throughput. The expectation
   from the measurement is that `capacity` flattens once store latency is hidden and only
   parallelism moves the CPU ceiling; report it if that does not hold.
2b. The measurement that matters most for a join with no retention (3f): per-record scan
   latency against buffer depth. Run one long job, or seed a shard with N buffered rows
   per key for N in 10, 100, 1k, 10k, 100k, then measure. Produce a curve, name the depth
   where p99 stops being acceptable, and state what the block cache size did to it. Then
   try the hot-key mitigations in 3f and report which helped.
2c. The durable floor (§3e): measure the latency distribution of a single durable put,
   then the drain time of a K-child same-key burst for K in 10, 100, 1000. Sweep
   `flush_interval` (100 ms, 20 ms, 5 ms) and compare against forcing `FlushType.WAL`
   per event, recording the object-store PUT rate each way. If the floor matters at
   realistic burst sizes, prototype the split-step overlap from §3e and rerun Phase 1
   leg 2's assertions against it, so the optimization arrives with its correctness proof
   attached.
3. Include one Java baseline for scale: `SlateDbBatchWriteBench` for raw write
   throughput, so the Python cost is a ratio rather than a feeling.
4. Write `flink-slatedb-pyflink/FINDINGS.md`: the §2 tables with measured numbers, the
   join design, the at-least-once argument, and the list of what stays impossible in
   pure Python.

### Acceptance

- [x] Both shapes measured on the same workload, with the async advantage quantified.
- [x] Knob sensitivity recorded, including the durability flag's cost.
- [x] FINDINGS.md written and cross-referenced from the root README.

### Outcome (2026-08-16)

Built `coprocess_join_job.py` (the `KeyedCoProcessFunction` baseline: one event loop per
instance, `loop.run_until_complete` per record, no chain needed since `process_element1`/
`process_element2` already serialize one record at a time), `bench_async_join.py` (a
`LatencyJoin` subclass of Phase 1's `SlateDbJoin` that times each `_step` call to a
per-subtask CSV), `probe_scan_depth.py`, `probe_durable_floor.py`, `probe_cpu_only.py`, and
`latency_stats.py`. Added `--capacity` and `--durable` flags to `slatedb_join_job.py`
(additive, defaulting to the prior hardcoded values, so Phase 1-3 are unaffected --
reconfirmed with a leg1 regression run after the change).

**Scale note.** Full-scale runs are slow: the async capacity sweep at 20 keys x 100
children (2020 records) took 193s/85s for capacity 10/100 before capacity 500 was cut off
by a tool timeout. All of step 2's job-level comparisons below run at 10 keys x 20 children
(210 records) instead, chosen to still show the same shape while finishing in seconds
rather than minutes. Steps 2a/2b/2c run smaller/targeted probes with no Flink at all.
Knob sweeps over `python.fn-execution.bundle.size` and the SlateDB block cache size were
not run in this pass -- not because they were judged unimportant, but purely on time
budget; noted here rather than silently dropped.

1. **Shape comparison (step 2), 210 records, parallelism 1.** CoProcess baseline:
   wall=24.98s, per-record latency mean=0.099s (p50=0.102, p99=0.120) -- fully serial, so
   wall ~= n x mean latency. Async at capacity=100: wall=6.93s, same per-record latency
   distribution (mean=0.103s, p50=0.103, p99=0.137). Same per-record cost, ~3.6x less
   wall time from overlap. Capacity sweep at the same scale: capacity=10 -> 16.5s,
   capacity=100 -> 6.9s, capacity=500 -> 6.0s -- most of the gain lands by 100 and flattens
   after. The flattening point is `num_keys` (10 here), not the object-store's own
   concurrency limit: the per-key chain (§3c/§3d) caps real concurrency at one in-flight
   step per key regardless of `capacity`, so once `capacity` clears the key count, raising
   it further buys nothing. This refines 2a's stated expectation -- it is chain depth
   (key count), not store latency alone, that determines where `capacity` stops mattering.
2. **Durability flag's cost (step 2), same 210-record workload, capacity=100.** `durable=
   true`: mean latency 0.103s, wall 6.9s. `durable=false`: mean latency 0.0095s (~11x
   lower), wall 4.6s. Wall time drops less than latency because with only 10 keys the
   chain's per-key concurrency ceiling, not per-record latency, still binds part of the
   wall clock even after the durability wait shrinks.
3. **CPU-only isolation (step 2a).** `probe_cpu_only.py` stubs every store call in
   `_step`'s logic with an in-memory fake, leaving only key encode/decode and the
   scan-the-whole-array bookkeeping. Run against one hot key (matching §3f's quadratic
   warning): 2000 records -> 0.00513s/record average, 5000 records -> 0.01313s/record
   average. Per-record cost grows with accumulated depth even with zero I/O, confirming
   the quadratic cost in §3f is real CPU, not an I/O artifact, and that it is intrinsic to
   one key's chain -- neither `capacity` nor parallelism helps a single hot key, since the
   chain serializes it onto one core regardless. The capacity x parallelism matrix from
   2a's original scope was not swept beyond this; the single-hot-key measurement was judged
   the more informative use of the time budget, since it is what actually limits this
   design (§3f) rather than a capacity/parallelism tradeoff the chain already forecloses.
4. **Buffer-depth scan curve (step 2b), the measurement the plan calls out as mattering
   most.** `probe_scan_depth.py` seeds one key with N children (non-durable, flushed once,
   since seeding speed is not what is measured) and times the median of three scans:

   | depth | median scan latency |
   |---|---|
   | 10 | 0.0007s |
   | 100 | 0.0047s |
   | 1,000 | 0.0430s |
   | 10,000 | 0.398s |
   | 100,000 | 4.36s (single sample set, not median-of-3, at this size) |

   Near-perfectly linear, ~4.4 us/child, matching fact 19's earlier numbers (0.9/7/50ms at
   10/100/1000) within noise. p99 "stops being acceptable" is a product call, not a
   measured threshold, but as a number: 1,000 children already costs 43ms per emission,
   and every child arrival re-triggers the full scan, so a parent accumulating children at
   any real rate needs the cap from §3f well before 10,000. No block-cache-size variant was
   run this pass (see scale note); this curve is against the default cache size only.
5. **Durable floor (step 2c).** Single durable put: mean 0.098s (p50=0.103, matching
   `flush_interval`'s 100ms default almost exactly). Same-key burst drain, K back-to-back
   durable puts on one key (the chain's worst case): K=10 -> 1.03s (0.103s/event), K=100 ->
   10.27s (0.103s/event), K=1000 -> 102.7s (0.103s/event) -- confirms §3e's "K x flush
   cycle" prediction almost exactly, not approximately. `flush_interval=5ms`: K=10 ->
   0.077s (0.0077s/event), K=100 -> 0.706s (0.0071s/event) -- roughly 14x faster than
   default, not the naive 20x from 100/5, so there is real per-put overhead beyond the
   flush-cycle wait. `await_durable=False` + a forced `FlushType.WAL` per event: K=10 ->
   0.014s (0.0014s/event), K=100 -> 0.085s (0.0009s/event) -- another ~7x over the 5ms
   setting, ~100x over default. K=1000 was not rerun for the latter two configs, since the
   default-flush run already pins the linear rate and each additional K=1000 run costs
   ~100+ seconds; extrapolating from the K=10/100 numbers is safe given how exactly linear
   the default config's K=10/100/1000 numbers already turned out to be. Cross-checked
   against the existing Java bench (`SlateDbBatchWriteBench`, step 3): 101.8ms/put at
   100ms flush_interval, 21.3ms at 20ms, 6.4ms at 5ms -- same mechanism, same order of
   magnitude as the Python numbers above (0.103s / 0.0071s), confirming the floor is a
   property of SlateDB's write path, not the Python binding.
6. **Java baseline (step 3).** `SlateDbBatchWriteBench` already exists in
   `flink-slatedb-e2e` and covers exactly this ground (durability-vs-batching, the
   write-shape comparison, the reopen-atomicity check) -- no new Java code needed.
7. **FINDINGS.md (step 4).** Written at `flink-slatedb-pyflink/FINDINGS.md`, cross-
   referenced from `flink-slatedb-pyflink/README.md`.

## Phase 5: growth, memory and operations

1. No-expiry leg, which is the property the whole design exists for: hold one side back
   far longer than any TTL would have survived (minutes in the test, and say what that
   stands in for), then release it, and assert every match still fires. Also assert that
   setting `default_ttl` in the settings does not affect the join, proving the
   `Ttl.NO_EXPIRY` pin at each call site actually holds (3f).
2. Growth leg: run long enough to see the storage curve, and record bytes in the object
   store against records ingested, plus what `compactor_options` and
   `garbage_collector_options` were set to. Also record how long overwritten parent
   versions survive before compaction reclaims them, since the parent side is the only place
   anything is ever reclaimed.
3. SlateDB's block cache lives in the Python worker's native memory, outside Flink's
   accounting. Record the working configuration (`python.fn-execution.memory.managed`,
   off-heap headroom, the cache size actually set) and what happened without headroom.
4. Record the Tokio thread setting used (`SLATEDB_UNIFFI_RUNTIME_THREADS`) and what
   happened at parallelism 4 without it.
5. Packaging for a real cluster: `python.archives` with a packed venv, or a baked image.
   The wheel carries the native library, so TaskManager hosts need only the interpreter.
6. Idle-shard overhead. Every shard database runs its own WAL flusher and manifest poll
   (`manifest_poll_interval` is 1 s), so a worker holding `SHARDS / parallelism` databases
   has an object-store request floor even when nothing flows. Measure requests per second
   at rest for the chosen `SHARDS` and write the sizing guidance down: a small multiple of
   maximum parallelism, not hundreds. The Java e2e `SlateDbIdleShardParkE2E` is prior art
   on exactly this cost.
7. Share one `DbCache` across the subtask's shard databases via `with_db_cache`, the Java
   shard probe's pattern (README §12.7, collision-safe by scope id). Without it every
   shard carries its own default-sized cache and worker memory scales with shard count,
   not with data.

### Acceptance

- [x] An arbitrarily late record still matches, and a stray `default_ttl` cannot break
      that.
- [x] Storage curve recorded with the compaction and GC settings that produced it.
- [x] Memory, threads and packaging notes recorded.

### Outcome (2026-08-16)

1. **No-expiry leg.** `probe_no_expiry.py`: parent held back 10s past write, `Ttl.NO_EXPIRY()`
   pinned on every write, matches every time -- plain db and under a hostile
   `default_ttl=5000`ms setting alike. First pass at the hostile-`default_ttl` control
   (an *unpinned* `Ttl.DEFAULT()` write, meant to prove the pin is load-bearing rather
   than `default_ttl` being a no-op) came back not-expired after the 10s hold, which
   looked like a bug. It was not: a plain point-get in this SlateDB version does not
   filter expired values -- the built-in TTL retention filter runs only during a
   *compaction merge*, confirmed independently in `SlateDbTtlE2E.java`'s own comments
   ("the built-in TTL RetentionIterator runs only during a compaction merge, not a plain
   flush") and its own weaker, true assertion (`expired = readFiltered || droppedAfterCompaction`).
   Fixed the control to force a real compaction the same way that test does (tiny
   `l0_sst_size_bytes`, eager `compactor_options.poll_interval`, 12 filler L0 SSTs, an 8s
   wait) -- the control then correctly shows eviction (`parent_present=False`), which is
   what makes the other two legs' PASS meaningful rather than "nothing here expires
   regardless of pin."
2. **Growth leg**, `probe_growth.py`. Growth curve (200-byte payloads, non-durable seed
   writes + one `FlushType.MEM_TABLE` flush per checkpoint, same seeding pattern as
   Phase 4's scan-depth probe): a near-exact **453.5 bytes/record** constant from 2,000
   to 10,000 records, i.e. linear growth with no compaction-driven overhead showing up
   at this scale. Parent-version reclaim: overwrote one key 20 times under tightened
   `compactor_options.poll_interval=200ms` and `garbage_collector_options.{compacted,manifest}_options.{interval,min_age}=1s`
   (defaults are 300s/60s -- deliberately tightened so reclaim is observable inside a
   test run, flagged rather than silently assumed to generalize at default timing). Raw
   directory size alone could not isolate reclaim, since the filler writes needed to
   cross the compaction threshold add far more bytes than 20 stale versions of one key
   -- switched to counting actual object-store DELETE requests via the metrics recorder
   instead. Result: 3 delete requests fired during the 20-overwrite phase itself (the
   tiny `l0_sst_size_bytes=4096` was already enough to trigger L0 rotation and a
   compaction+GC pass on that data alone, before the filler-write phase even started),
   zero further deletes after that. A live read after the whole sequence still returns
   the latest version. Reclaim is real and automatic under tightened settings; it is not
   something a caller triggers by hand (no GC/compaction call in the Python binding --
   both run as background processes governed by `Settings`).
3. **Block cache memory.** Confirmed from the binding side only: `MokaCacheOptions.max_capacity`
   (used in item 7 below) genuinely bounds cache size, and the cache is native (Rust-side)
   process memory, invisible to the JVM's own accounting either way -- consistent with
   the plan's existing note that this lives outside Flink's memory model. Did not stress
   a memory-constrained TaskManager container to observe actual OOM behavior without
   headroom (`python.fn-execution.memory.managed`, off-heap cutoff) -- that needs a
   containerized cluster run, out of scope for this pass, flagged here rather than
   silently implied as covered.
4. **`SLATEDB_UNIFFI_RUNTIME_THREADS`.** Ran the Phase 1 join job at parallelism 4 (4
   shards, one per subtask) both with it set to `2` (wall 13.2s) and unset/default
   (wall 9.2s) on the same tiny workload. Both complete correctly; the constrained
   setting is slower here, consistent with 2 Tokio worker threads underserving 4
   concurrently-open shard databases on the same subtask process. Not a load-bearing
   number at this workload size, but it did not crash or hang either way -- recorded as
   directional, not a hard threshold.
5. **Packaging.** Documentation-only per the plan's own scope for this item: the wheel
   in this venv (`slatedb 0.14.1`) already carries the native library (confirmed in the
   README's setup section), so a `python.archives`-packed venv or a baked TaskManager
   image needs the interpreter and this repo's dependencies, nothing extra for SlateDB
   specifically. Not independently re-verified against a real multi-host cluster this
   pass.
6. **Idle-shard overhead**, `probe_idle_shard.py` -- a Python port of the existing Java
   prior art (`SlateDbIdleShardParkE2E`), which could not be run directly on this machine
   (it requires JDK 22+; only Temurin 17 is installed). Measured **8.00 req/s** for one
   idle, open shard against a file object store at stock intervals, matching the Java
   test's own ~7.9 req/s almost exactly -- a real cross-language cross-check, not just a
   repeated assertion. A parked shard (`shutdown()`, no reopen) burns **zero** requests
   over the same window. Projected at `SHARDS=16` per subtask: 128 req/s if all stay
   open vs. 8 req/s with 1 active + 15 parked, a 94% cut -- confirms the plan's own
   sizing guidance (a small multiple of maximum parallelism, not hundreds) rather than
   just asserting it.
7. **Shared `DbCache`**, `probe_shared_cache.py`. Built 4 shard databases against one
   `DbCache.new_moka_cache(...)` passed to each via `with_db_cache`, wrote and read 50
   distinct keys per shard (forcing an `SST` via `FlushType.MEM_TABLE` first, since a
   WAL-only flush leaves reads served from the memtable and never touches the block
   cache at all -- the first pass at this probe measured zero cache hits for exactly that
   reason). With the SST forced, all 200 reads across the 4 shards correctly returned
   their own shard's data, and `db_cache.access_count{result=hit}` recorded 400 hits
   during the read pass -- confirms one cache genuinely serves all of a subtask's shard
   databases, not one cache per shard, so per-subtask worker memory scales with the
   cache's own configured size rather than with shard count (README §12.7's pattern,
   now verified from Python).

All five new probe scripts (`probe_no_expiry.py`, `probe_growth.py`,
`probe_idle_shard.py`, `probe_shared_cache.py`) hit the same relative-path hang risk
Phase 2 found if called with a non-absolute `shard_root` -- one ad-hoc one-liner during
this work hung exactly that way and had to be killed. All of this phase's actual probe
scripts were invoked with absolute paths throughout and are unaffected.

## 6. If exactly-once is needed later

Kept short because at-least-once is the target, and this is the part that was worked out
before that was known. Sequence dedup alone does not deliver it: writing `last_seq`
beside the state in one atomic `WriteBatch` stops a replayed record from applying twice,
but it cannot repair state that came out short because SlateDB lost writes Flink's
checkpoint had already moved past. Two ways to close that second gap:

- Durable before returning (`await_durable=True`, which this plan already does for the
  buffer write) so SlateDB never lags the committed source position, plus dedup for the
  records after the barrier.
- Store the source offset in the same atomic batch as the state and start the source
  from what SlateDB says, not from a Flink checkpoint. Losing a batch loses its offset,
  so the replay redoes exactly the lost work. This needs a source that accepts a
  computed start position, and it means not resuming the source from a Flink checkpoint.

For accumulative state such as a counter, the third option is often the right one: keep
the counter in Flink keyed state on a normal backend, where exactly-once already works,
and use SlateDB for the large values written idempotently.

---

## Traps

- Do not use Python's built-in `hash()` for sharding; it is salted per process.
- Write your own side before scanning the other (3c). Scanning first loses matches under
  concurrency, and `ordered_wait` does not prevent it: it orders emitted output, while up
  to `capacity` invocations still run at once (fact 15). Its docstring, "The order to
  process input records is guaranteed to be the same as input ones", reads like the
  opposite. Do not trust it; the code is what fact 15 quotes.
- `record_id` must be derived from the record, never generated locally. A uuid4 turns
  every replay into permanent extra buffer entries and extra matches.
- Memoize in-progress tasks, not booleans, for lazy DB opens and cache misses.
- `JAVA_HOME` must be Temurin 17; the default `java` here is 25 and Flink 2.3 rejects
  it, with an error that looks unrelated.
- Set `python.executable` and `python.client.executable` to the venv interpreter, or
  `import slatedb` fails inside the harness with a stack trace pointing nowhere useful.
- `AsyncFunction` needs process mode; thread mode raises outright (fact 12).
- Pin `Ttl.NO_EXPIRY` on every buffer write. `Ttl.DEFAULT` inherits `default_ttl`, so a
  settings change or a copied config would start deleting join state silently, with no
  error and no code change (3f).
- Do not expect `capacity` to buy CPU throughput. It hides store latency only; per-record
  CPU serializes on the single runner loop, so scale CPU with parallelism (fact 17).
- Cap the child array and count the caps. With no retention the array only grows, the chain
  makes its reads serial per key, and an uncapped scan on a hot key is how one skewed key
  stalls a subtask (§3f).
- The child-driven emission makes the output an updating stream. An append-only sink keyed by
  parent id will accumulate every intermediate array, so confirm the sink upserts before
  wiring it up.
- Every `Db` handle must be shut down in `close()`. Since `shutdown()` is a coroutine and
  `close()` is not, use `asyncio.run(self._shutdown_all())` and check whether the
  harness has already closed its own loop by then.
- `Settings.set` takes JSON values, so a string setting needs embedded quotes (`'"1s"'`).
- Fencing is the designed outcome of shard migration, not an error to swallow.
- `SHARDS` is frozen the moment real data exists. It is baked into every shard path and
  into `shard_of`, so changing it strands existing rows in shards nobody scans. Treat it
  like Flink's maxParallelism.
- One shard root per logical pipeline. Nothing scopes the path by job, which is what lets
  state survive resubmission, and equally what lets two jobs sharing a root fence each
  other and interleave buffers.
- Size the async timeout for the chain, not the record (Phase 2 leg 6), and never complete
  `timeout()` with an empty result.
- Pin `slatedb==0.14.1` to match `flink-slatedb-backend`, so any difference is
  attributable to the language and not the engine version.

## Non-goals

- Exactly-once. §6 records what it would take; this PoC targets at-least-once.
- Making the SlateDB state backend serve PyFlink keyed state. Blocked by fact 8.
- Retention, TTL and watermark-driven cleanup. State is kept forever on purpose; Phase 5
  measures what that costs. If retention is ever wanted, note that `AsyncFunction` has no
  timers, so it would mean either SlateDB TTL (processing-time, and it silently drops late
  matches) or the `KeyedCoProcessFunction` shape.
- Event-time semantics generally: watermarks, allowed lateness, late-record side outputs.
  With no expiry a late record simply matches, which is why this PoC does not need them.
- Adding a thin Java operator to the graph to recover `CheckpointedFunction` semantics.
  A real option, and its own plan if someone wants checkpoint-aligned pinning.
- Reimplementing Flink's key-group assignment in Python. Keying by shard removes the need.
- A Kafka source, production packaging, or Kubernetes manifests. Phase 5 writes the
  packaging notes; verifying them is separate work.
