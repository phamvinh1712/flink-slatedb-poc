# FINDINGS.md

Numbers and conclusions from `PYFLINK-JOIN-PLAN.md`'s Phase 4. Full narrative and all
measured facts live in that plan; this file is the tables plus the design and
at-least-once argument in one place.

## The join design

One parent event matches many child events. SlateDB holds the join buffer, reached
directly from Python via the `slatedb` binding, keyed by `shard_of(join_key)` (never
`join_key` itself, so a shard's ownership does not change every time a new key appears).
Each emission carries the parent plus its full child array (or a truncated one, marked as
such past `max_children`). Own side is always written before the other side is read
(write-before-scan), which is what makes duplicate-but-not-lost emissions the only failure
mode under concurrent same-key traffic, and a per-key async chain (§3c/§3d of the plan)
keeps each key's emissions strictly ordered even though different keys run fully
concurrently.

`AsyncFunction` is the right shape for PyFlink specifically because retention is
unbounded (§3f) and unbounded state needs no timer, which is the one thing
`AsyncFunction` cannot do and does not need to here. `KeyedProcessFunction`/
`KeyedCoProcessFunction` cannot reach the SlateDB state backend from Python at all (fact 8:
`createKeyedStateBackend` requires Flink's async-state path, which PyFlink's
`data_stream.py` does not expose), so reaching SlateDB directly from Python code, rather
than through Flink state, is the only option regardless of shape.

## At-least-once, not exactly-once

The checkpoint barrier drains in-flight `async_invoke` calls (confirmed in Phase 0; see
the root README) but has no way to pin a SlateDB checkpoint to a Flink checkpoint from
Python (fact 7: no `CheckpointedFunction`, no non-broadcast operator state). A record
written with `await_durable=False` can be lost in an unclean-kill window even though
Flink's own checkpoint already advanced past it, and nothing replays it -- so the design
defaults to `await_durable=True` on every buffer write, which is the one write that must
survive a crash for at-least-once to hold. Phase 2 verified this directly: failover
recovery leaves every key's array complete and shows duplicate emissions (expected, and
harmless under an upsert-keyed sink), buffer entry counts stay exact across a restart, and
the non-durable kill leg loses real writes in the SIGKILL window, which is exactly why the
default is durable.

## What stays impossible in pure Python

- No `CheckpointedFunction`, no non-broadcast `OperatorStateStore` -- a Python job cannot
  pin its own SlateDB checkpoint to a Flink checkpoint or roll one back on failover the way
  the Java manual-keyed recipe does.
- No Flink keyed state on the SlateDB backend at all from PyFlink (fact 8) -- direct
  binding access is not a choice among several, it is the only path.
- `AsyncFunction` has no timers and no keyed state of its own (fact 12) -- fine for this
  unbounded-retention design, but rules out anything needing a timer inside the same
  operator.

## Shape comparison: async vs. `KeyedCoProcessFunction`

210-record workload (10 keys x 20 children), parallelism 1, `await_durable=True`:

| shape | wall time | per-record latency (mean / p50 / p99) |
|---|---|---|
| `KeyedCoProcessFunction` (sync, one loop, `run_until_complete` per record) | 24.98s | 0.099s / 0.102s / 0.120s |
| `AsyncFunction`, capacity=100 | 6.93s | 0.103s / 0.103s / 0.137s |

Same per-record cost either way -- the store call dominates, not the Python glue around
it. The async shape's advantage is wall time from overlap (~3.6x here), not lower
per-record latency.

**Capacity sweep**, same workload: capacity=10 -> 16.5s, capacity=100 -> 6.9s, capacity=
500 -> 6.0s. Most of the gain lands by 100 and flattens after. The flattening point is
`num_keys`, not an object-store concurrency limit: the per-key chain caps real
concurrency at one in-flight step per key, so raising `capacity` past the key count buys
nothing further. Scale up parallelism (which buys real, independent CPU cores) rather than
`capacity` (which only buys I/O overlap) to move the ceiling once `capacity` clears the
key count.

**Durability flag's cost**, same workload, capacity=100: `durable=true` -> mean latency
0.103s, wall 6.9s; `durable=false` -> mean latency 0.0095s (~11x lower), wall 4.6s. Wall
time drops less than latency because the chain's per-key concurrency ceiling (10 keys)
still binds part of the wall clock even after the per-record wait shrinks.

## Per-record CPU floor (I/O stubbed out)

One hot key, store calls replaced with an in-memory fake (so this is pure Python
bookkeeping plus the scan-the-whole-array loop, zero I/O):

| accumulated records | average per-record CPU |
|---|---|
| 2,000 | 0.00513s |
| 5,000 | 0.01313s |

Grows with depth even at zero I/O -- the quadratic cost §3f warns about is real CPU from
re-scanning a growing array on every arrival, not an I/O artifact, and it is intrinsic to
one key's chain: neither `capacity` nor parallelism helps a single hot key, since the
chain serializes it onto one core regardless of either knob.

## Scan latency vs. buffer depth

The measurement that matters most for a no-retention join: cost of reading one key's full
array back, as a function of how many children it holds.

| depth | median scan latency |
|---|---|
| 10 | 0.0007s |
| 100 | 0.0047s |
| 1,000 | 0.0430s |
| 10,000 | 0.398s |
| 100,000 | 4.36s |

Near-perfectly linear, ~4.4 microseconds per child, against the default block cache size
(no cache-size sweep run this pass). 1,000 children already costs 43ms per emission, and
every child arrival re-triggers the full scan -- the cap from §3f (truncate, count the
truncation, say so in the output) is a product decision to make well before depth reaches
five figures for any key receiving arrivals at a real rate.

## The durable floor

Single durable put: mean 0.098s, tracking the default 100ms `flush_interval` almost
exactly. Same-key burst of K back-to-back durable writes (the chain's worst case, since
the chain serializes same-key steps onto one flush-cycle wait each):

| config | K=10 (s/event) | K=100 (s/event) | K=1000 (s/event) |
|---|---|---|---|
| default flush_interval (100ms), durable=true | 0.103 | 0.103 | 0.103 |
| flush_interval=5ms, durable=true | 0.0077 | 0.0071 | not rerun (see below) |
| durable=false + forced `FlushType.WAL` per event | 0.0014 | 0.0009 | not rerun (see below) |

K=1000 was measured only for the default config (102.7s total); the other two configs'
K=10/100 numbers already track their own K=10/100 rate exactly linearly, and the default
config's own K=10/100/1000 numbers are linear to three decimal places, so extrapolating
K=1000 for the other two rather than spending another ~100s per config was the better use
of the time budget -- flagged here rather than silently assumed.

flush_interval=5ms lands ~14x faster than default, not the naive 20x from 100/5, so there
is real per-put overhead beyond the flush-cycle wait itself. Forcing `FlushType.WAL` per
non-durable write is faster still (~7x over the 5ms setting, ~100x over default), at the
cost of one explicit flush call per event instead of relying on the timer.

Cross-checked against the existing Java bench, `SlateDbBatchWriteBench`
(`flink-slatedb-e2e`): 101.8ms/put at 100ms `flush_interval`, 21.3ms at 20ms, 6.4ms at
5ms. Same mechanism, same order of magnitude as the Python numbers above -- the floor is a
property of SlateDB's write path itself, not an artifact of the Python binding.

## No-expiry, growth and operations (Phase 5)

**TTL is compaction-gated, not read-gated.** A plain point-get does not filter expired
values in this SlateDB version -- the built-in TTL retention filter runs only during a
compaction merge (confirmed independently by `SlateDbTtlE2E.java`'s own comments and its
own weaker, true assertion). `Ttl.NO_EXPIRY()` pinned on every buffer write matches
correctly even under a hostile `default_ttl=5000ms` database setting and a 10s hold; the
negative control (an unpinned `Ttl.DEFAULT()` write under the same hostile setting) only
demonstrates real eviction once a compaction is actually forced -- without forcing one,
it reads back present regardless of whether `default_ttl` does anything at all, which
would have made the earlier legs' PASS meaningless.

**Growth curve**: 453.5 bytes/record, exactly linear from 2,000 to 10,000 records
(200-byte payloads, non-durable seed writes + one `MEM_TABLE` flush per checkpoint).

**Parent-version reclaim** is real and automatic under tightened `compactor_options` /
`garbage_collector_options` (defaults are 300s/60s; tightened to 200ms/1s here so it's
observable inside a test run -- flagged, not assumed to generalize at default timing).
Raw directory size cannot isolate reclaim from the filler writes needed to trigger
compaction; counting object-store DELETE requests via the metrics recorder can, and
showed 3 deletes fire automatically once `l0_sst_size_bytes` is small enough to rotate
L0, with a correct live read afterward. Nothing in the Python binding triggers GC or
compaction by hand -- both run as background processes governed entirely by `Settings`.

**Idle-shard cost**: 8.00 req/s per idle open shard (file store, stock intervals),
matching the existing Java `SlateDbIdleShardParkE2E` prior art's ~7.9 req/s almost
exactly -- a real cross-language cross-check. A parked shard (clean `shutdown()`, no
reopen) burns zero requests over the same window. At `SHARDS=16` per subtask: 128 req/s
all-open vs. 8 req/s with 1 active + 15 parked (94% cut).

**Shared `DbCache`** (`with_db_cache`) genuinely serves reads across every shard
database it's attached to, not one cache per shard -- confirmed via
`db_cache.access_count{result=hit}` (400 hits across 4 shards' 200 reads), but only once
the read path actually touches an SST: a WAL-only flush leaves reads served from the
memtable and shows zero cache hits regardless of sharing.

**`SLATEDB_UNIFFI_RUNTIME_THREADS`**: at parallelism 4 (4 concurrently-open shards per
subtask), setting it to 2 measured slower (13.2s) than leaving it unset/default (9.2s) on
the same tiny workload -- directional, not a hard threshold at this scale, but consistent
with too few Tokio worker threads underserving concurrently-open shards.

## Knobs not swept this pass

`python.fn-execution.bundle.size` and a cache-size sweep (Phase 4) were both named in the
plan's step 2 but not measured, purely on time budget -- not because either was judged
unimportant. Memory behavior under a genuinely memory-constrained TaskManager container
(`python.fn-execution.memory.managed`, off-heap cutoff, actual OOM without headroom --
Phase 5 step 3) needs a containerized cluster run and was not exercised here; the block
cache's own size bound (`MokaCacheOptions.max_capacity`) was confirmed from the binding
side only. Packaging (Phase 5 step 5) was not independently verified against a real
multi-host cluster. Recorded here so each gap is visible rather than silently implied to
be covered.
