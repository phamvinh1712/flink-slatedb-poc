# BOOTSTRAP-RECOVERY-BACKEND-PLAN.md

Recover a job's keyed state from the SlateDB object store alone, after the Flink
checkpoint (`_metadata`) is lost or deleted. Scope: the pluggable state backend, where
`SlateDbKeyedStateBackend` owns the database and Flink owns the handle.

The other way to use SlateDB with Flink is to open it yourself inside a
`KeyedProcessFunction`, which the `flink-slatedb-e2e` probes already do. That route has
a different recovery story and a much smaller amount of missing work; it lives in
`MANUAL-KEYED-FUNCTION-PLAN.md`. The PyFlink version of that route is in
`PYFLINK-JOIN-PLAN.md`.

Today the loss is fatal here. On a fresh start `SlateDbResource.open` builds an empty
database in a new generation directory and never looks at existing data, and the
resubmitted job's path contains its new JobID anyway. Meanwhile the state bytes are
still sitting in the store: every completed Flink checkpoint pinned a detached SlateDB
checkpoint named `flink-cp-<id>`, and pin lifetime is unbounded by default. This plan
adds the missing pieces: a small registry manifest written inside the database so it
becomes self-describing, and a bootstrap mode that discovers the newest consistent pin
set under an old job's path and restores from it through the existing clone/copy flow.

Execution date convention: append `### Outcome (<date>)` under each phase as you
finish it, same as COVERAGE-GAP-PLAN.md.

---

## 0. Ordering and gates

- Gate: `mvn -q test-compile` must pass before you start. If it fails and main-source
  mtimes are minutes old, another agent is mid-refactor (SIMPLIFICATION-PLAN.md or
  COVERAGE-FOLLOWUP-PLAN.md). Wait; do not fix or race their edits.
- This plan touches `SlateDbResource`, `SlateDbStateBackend`, `SlateDbOptions`,
  `SlateDbKeyedStateBackend`, and adds two or three new classes. COVERAGE-FOLLOWUP
  Phase 1 edits `SlateDbStateExecutor`, which this plan does not touch.
- Line numbers below were read on 2026-08-16 and will drift. Navigate by symbol name.

---

## 1. Verified facts (2026-08-16)

1. Fresh open never adopts data. With no restore handles, `SlateDbResource.open`
   calls `freeGeneration()` and builds an empty DB there. Restore requires
   `SlateDbCheckpointPointer` handles; any other handle type is refused, except the
   canonical-import branch (`SlateDbCanonicalImporter.isCanonicalRestore`).
2. Path layout is `<root>/<jobID>/op-<hash>/<subtask>/g<N>`
   (`SlateDbStateBackend.dbPathFor`). The operator hash is
   `Integer.toHexString(operatorIdentifier.hashCode() & 0x7fffffff)`, so a new job
   with the same `.uid()`s computes the same hash. Attempt number is deliberately
   absent. Generations are contiguous from `g0` (`freeGeneration` picks the first
   empty one; nothing ever deletes a generation directory).
3. Pins are detached checkpoints named `flink-cp-<id>` or `flink-sp-<id>`
   (`SlateDbResource.checkpoint`). `state.backend.slatedb.checkpoint.lifetime`
   defaults to `Duration.ZERO`, which means unbounded, so a dead job's pins survive
   until something deletes them. Deletion happens only on Flink subsume/abort
   (`deleteCheckpoint`) or on a later restore's orphan sweep of its own source paths
   (`sweepOrphanedCheckpoints`). A fresh start sweeps nothing.
4. Per-subtask latest manifests are mutually inconsistent (each subtask flushes on
   its own schedule). The pinned checkpoints are the consistent cuts. Flink
   checkpoint ids are monotonic for the life of a job, including across restarts, so
   a given id appears in exactly one generation per subtask path.
5. Cross-path reads without cloning exist: `copySlice` uses
   `new DbReaderBuilder(path, store)` plus `withCheckpointId(...)` to scan a pin.
   `databaseExistsAt` probes a path with `readManifest(null)` in about a millisecond
   locally. `Admin.listCheckpoints(null)` lists a path's pins (used by
   `refreshCheckpoints` and `sweepBelow`).
6. The whole restore flow consumes plain pointer values: `pickBase` (largest key
   group overlap wins), `cloneFrom` (projection-clipped clone; the top key group's
   end bound is null, meaning unbounded), `copyNonBaseSources`/`copySlice`
   (scan-copy with `idTranslation` stateId rewrite), `overlapWithOwnRange`. Pointer
   fields: dbPath, slateCheckpointId, keyGroupRange, checkpointId, stateIds map.
   Nothing in this flow cares where the pointers came from.
7. The state-name-to-stateId map exists only in the pointer, which lives only in the
   Flink checkpoint. DESIGN-GAP-PLAN.md Phase 3 (unexecuted) adds serializer
   snapshots to the pointer, still pointer-carried. Nothing inside the DB names its
   states. This is the gap that makes lost `_metadata` unrecoverable.
8. Timers are heap-only by design (`state.backend.slatedb.timers.heap` guard in
   `SlateDbStateBackend`); they ride the raw keyed stream inside the Flink
   checkpoint. Source offsets and all operator state also live only in the Flink
   checkpoint. None of that is recoverable from SlateDB, ever.
9. Key encoding is `[keyGroup 1-2B big-endian][stateId 2B][key][namespace][userKey?]`
   (`SlateDbKeyEncoder`). Prefix width is 2 bytes when maxParallelism > 256, else 1.
   Max key group is 32767, so with a 2-byte prefix the first byte never exceeds 0x7F.
   stateIds are minted by a counter seeded above the highest restored id
   (`SlateDbKeyedStateBackend.stateIdFor`, `SlateDbResource.nextFreeStateId`).
10. `flinkCheckpointIdOf` parses `flink-cp-` names only. The sweep depends on that
    (it must never touch savepoint pins). Discovery needs both prefixes, so it gets
    its own parser; do not widen the existing one.
11. Options namespace is `state.backend.slatedb.*` with dotted subgroups
    (`checkpoint.lifetime`, `checkpoint.sweep-orphans`, `timers.heap`).
12. `MAX_GENERATION_PROBE` is 1024.

---

## 2. What bootstrap can and cannot recover

Recoverable, at the newest checkpoint completed by every subtask:

- All keyed state: value, list, map, reducing, aggregating.
- TTL state, including its timestamps (they ride inside the value bytes).

Gone with the Flink checkpoint, unrecoverable by construction (fact 8):

- Source offsets and every other piece of operator state. Sources restart per their
  fresh-start configuration. Expect duplicates or gaps; exactly-once with the
  outside world does not survive a bootstrap.
- Timers. A window that was in flight keeps its accumulated state but its firing
  timer is gone, so it never fires. Its state sits there until TTL or a same-window
  late record re-registers a timer. Document this; do not try to fix it here.

Operator runbook (put a polished version in the README in Phase 4):

1. Confirm the old job is dead. Bootstrapping under a live writer is user error.
2. Resubmit the job with the same `.uid()`s and the same maxParallelism, plus
   `state.backend.slatedb.bootstrap.path: <root>/<old-jobID>`.
3. Watch for the `Bootstrap-restored` INFO line on every subtask.
4. After the first successful checkpoint of the new job, remove the option. If it
   stays set and the new job's checkpoint is ever lost too, a fresh start would
   silently time-travel back to the old job's data.
5. Keep the old job's directory. The bootstrap clones from its pins, and clones
   reference the parent's SSTs. Deleting the old path corrupts the new job.

---

## 3. Design

### 3a. Registry manifest, written inside the DB

One reserved key, overwritten on every checkpoint and savepoint, making each
database self-describing.

Key bytes: `0xFF 0xFF 0xFF 0xFF` followed by ASCII `flink-registry`. Why this works
at both prefix widths:

- Width 2: the first two bytes parse as key group 65535, above the valid maximum of
  32767, so the key sorts above every state key and no per-state scan reaches it.
- Width 1: the first byte parses as key group 255, which can be real, but the next
  two bytes parse as stateId 0xFFFF, which is reserved (below).

Reserved stateId rule: 0xFFFF is never minted. Add a guard to both minting sites
(`stateIdFor`, `nextFreeStateId`): throw `IllegalStateException` before handing out
0xFFFF. Nobody registers 65535 states; the guard exists so the reserved slot is a
fact, not a hope. In `copySlice`, skip any key whose `extractStateId` reads 0xFFFF
instead of counting it as untranslated; the skip goes before the translation lookup.

Two harmless corners, worth a comment where they occur: the clone projection clips
the registry away for every subtask except the one owning the top key group (null
end bound, fact 6), and a scan-copy slice touching the top of the keyspace would
meet the key (hence the skip). Either way the next checkpoint rewrites it.

Value layout, via `DataOutputSerializer`:

```
short  formatVersion = 1
int    numberOfKeyGroups          // the job's maxParallelism
int    keyGroupStart, keyGroupEnd // this subtask's range, inclusive
int    stateCount
per state: writeUTF(name), writeInt(id)
byte   hasSerializerSection = 0   // DESIGN-GAP-PLAN Phase 3 flips this to 1 and
                                  // appends StateMetaInfoSnapshot bytes
```

Write point: inside `SlateDbResource.checkpoint(...)`, before the memtable flush.
Order matters: the pin only sees flushed data, so it is put, then flush, then pin.
The method already receives the stateIds map; the range and numberOfKeyGroups are
fields. Write with a single-entry `WriteBatch` and `NON_DURABLE`, same as
`copySlice`. Encoding/decoding lives in a new class `SlateDbRegistryManifest`
(package-private, static encode/decode, the key as a constant).

### 3b. Discovery

New class `SlateDbBootstrap` (package-private, works on an `ObjectStore` plus the
configured path; keep `SlateDbResource` lifecycle-only). Algorithm:

```
discover(store, bootstrapPath, operatorHash, ownNumberOfKeyGroups):
  for idx in 0 .. ownNumberOfKeyGroups-1:
    subtaskBase = bootstrapPath + "/op-" + operatorHash + "/" + idx
    generations = probe g0 upward, stop at first path with no database   // fact 2
    if generations is empty:
      if idx == 0: fail "nothing to bootstrap at <subtaskBase>"
      oldParallelism = idx; break
    pins[idx] = for each generation, listCheckpoints and keep names matching
                flink-cp-<id> or flink-sp-<id>, mapping id -> (genPath, slateCpId)
  cut = highest id present in pins[idx] for every idx
        // none in common: fail, and the message lists each subtask's newest id
  for each idx:
    registry = read the registry key from (genPath, slateCpId) at the cut,
               via DbReaderBuilder + withCheckpointId
        // missing key: fail "pin predates the registry manifest (needs backend
        // version with BOOTSTRAP-RECOVERY-BACKEND-PLAN Phase 1)"
    validate registry.numberOfKeyGroups == ownNumberOfKeyGroups, else fail naming both
    pointer[idx] = SlateDbCheckpointPointer(genPath, slateCpId,
                   registry.keyGroupRange, cut, registry.stateIds)
  validate the ranges are disjoint and their union covers [0, ownNumberOfKeyGroups)
  exactly, else fail listing the holes
  return pointers
```

Notes for the implementer:

- Check whether `DbReader` has a point `get`; if only `scan` exists, scan the
  one-key range starting at the registry key. `javap` over the uniffi jar answers
  this in a minute.
- Reading the registry per source is what makes scale-down work: `idTranslation`
  needs each source's own stateIds map, and the synthesized pointers carry it.
- Every subtask of the new job runs discovery independently. It is deterministic
  given identical store contents, which is exactly why the old job must be dead.
- Both pin prefixes count. Savepoint pins are unbounded-lifetime cuts and share the
  checkpoint id counter, so `flink-sp-9` newer than `flink-cp-8` wins.

### 3c. Wiring and config

New option in `SlateDbOptions`:

```
state.backend.slatedb.bootstrap.path   stringType, no default
```

Description text should say: read-only recovery source for a job whose Flink
checkpoint is lost; ignored whenever Flink supplies restore handles; remove after
the first successful checkpoint.

In `SlateDbStateBackend`, thread it through like the existing options, into the
`SlateDbResource` constructor. In `SlateDbResource.open`, after the canonical
branch: if restore handles are empty and the bootstrap path is set, call
`SlateDbBootstrap.discover(...)`, filter the returned pointers with
`overlapWithOwnRange(...) > 0`, and use them as `sources`. From there the existing
flow runs unchanged: `pickBase`, `restoredStateIds.putAll(base.stateIds())`,
`cloneFrom`, `copyNonBaseSources`.

Two rules on top:

- Never sweep bootstrap sources. `sweepOrphanedCheckpoints` must not run against
  another job's paths, dead or alive. Guard it with a boolean set by the bootstrap
  branch.
- If restore handles are non-empty and the option is set, ignore the option and log
  a WARN saying Flink's own restore won.

Log the result at INFO, one line, greppable: `Bootstrap-restored <kgRange> from
<path> at checkpoint <id>; source offsets, operator state and timers start fresh`.

---

## Phase 1: registry manifest

1. Add `SlateDbRegistryManifest` with the key constant, `encode(numberOfKeyGroups,
   keyGroupRange, stateIds)` and `decode(bytes)`, layout per 3a. Reject unknown
   `formatVersion` in decode with the version in the message.
2. Add the reserved-id guards to `stateIdFor` and `nextFreeStateId`.
3. Write the manifest in `SlateDbResource.checkpoint(...)` before the flush.
4. Add the reserved-id skip in `copySlice`.
5. Tests, new `SlateDbRegistryManifestTest` (plain JUnit):
   - encode/decode roundtrip, including an empty stateIds map;
   - golden test pinning the exact key bytes, so nobody changes them silently;
   - decode of a bumped formatVersion fails with the version named;
   - a checkpoint taken through `SlateDbResource` contains the key (drive a real
     resource against a `file:///` temp store; copy the setup from
     `SlateDbStateBackendV2Test`), and its content decodes to the registered states.

### Acceptance

- [ ] Every checkpoint and savepoint pin contains a decodable registry manifest.
- [ ] stateId 0xFFFF cannot be minted; scan-copy skips reserved keys without the
      untranslated warning.
- [ ] Existing tests keep their classifications (the DB grows by one small key; the
      pointer does not grow at all).

## Phase 2: discovery and bootstrap restore

1. Add `SlateDbBootstrap` per 3b, plus the both-prefix pin-name parser (private to
   it; leave `flinkCheckpointIdOf` alone, fact 10).
2. Add the option per 3c, thread it into `SlateDbResource`, add the open-branch, the
   sweep guard, the WARN on precedence, the INFO on success.
3. Tests, new `SlateDbBootstrapDiscoveryTest` (JUnit, `file:///` temp store). Build
   fixtures by driving real backends/resources where possible and planting raw
   registry bytes where a negative case needs a lie:
   - two subtasks with pins cp-1..cp-3 where subtask 1 lacks cp-3: cut is 2;
   - a generation split (subtask 0: g0 holds cp-1, g1 holds cp-2 and cp-3): the cut
     resolves to the right generation;
   - newest common pin is a savepoint (`flink-sp-4`): picked;
   - registry claims numberOfKeyGroups 8, discovery runs with 16: fails naming both;
   - planted registries covering [0,3] and [6,7] of 8: fails listing [4,5];
   - pin with no registry key: fails with the predates-the-manifest message;
   - empty path: fails with nothing-to-bootstrap;
   - no common id: fails listing each subtask's newest.

### Acceptance

- [ ] Discovery is deterministic and picks the newest common cut across subtasks,
      generations, and both pin prefixes.
- [ ] Every negative case above fails with its specced message; none of them leaves
      a half-written generation behind (`freeGeneration` runs after discovery, so a
      discovery failure creates nothing).

## Phase 3: end-to-end recovery main

1. New main `SlateDbBootstrapRecoveryTest` following the existing loop-main pattern
   (MiniCluster, observation files, exit code). Legs:
   - Leg 1, the scenario itself: job A (maxParallelism 8, parallelism 2) with value,
     list, map, reducing, one TTL'd value state, and an event-time window left
     pending; several completed checkpoints to a retained externalized checkpoint
     dir; record expected per-key values as of the last completed checkpoint; cancel
     job A; delete the Flink checkpoint directory outright; run job B (fresh submit,
     same graph, same uids, bootstrap path pointing at job A's directory,
     parallelism 2); assert every keyed value matches the recording, assert the
     sources restarted from the beginning, assert the pending window did not fire
     after the watermark passes its end (that is the documented cost, pin it).
   - Leg 2, rescale: repeat the bootstrap at parallelism 3 (clone plus clip) and
     parallelism 1 (scan-copy merge through `idTranslation`).
   - Leg 3, width-1 corner: one bootstrap at maxParallelism 256 with a scale-down,
     so the registry key's first byte parses as a real key group and the reserved-id
     skip is exercised on a live scan-copy.
   - Leg 4, precedence: restore job B from its own first checkpoint with the
     bootstrap option still set; assert Flink's handles won and the WARN fired.
2. Wire it: surefire include if it carries JUnit tests, run-tests.sh loop entry
   either way. TEST-SPEED-PLAN.md Phase 0 adds a timing table to run-tests.sh; if
   that landed first, the new entry shows up there for free.

### Acceptance

- [ ] Leg 1 recovers all keyed state with the `_metadata` gone. The two losses
      (source position, pending window) are asserted, so they are documented by a
      test.
- [ ] Rescale legs green both directions; width-1 leg green.
- [ ] run-tests.sh overall classification logic still holds (coordinate with the
      known-failures allowlist if COVERAGE-FOLLOWUP Phase 2 landed first).

## Phase 4: docs and dry-run probe

1. README: add a section "Recovering from a lost Flink checkpoint" next to the
   checkpointing material, containing the runbook from §2, the recoverable/lost
   split, the unbounded-pin-lifetime fact, and the keep-the-old-path rule. Number it
   with the next free § and cite it from the new code's javadoc. Mention that the
   manual route has its own, simpler recovery (`MANUAL-KEYED-FUNCTION-PLAN.md`).
2. DESIGN-GAP-PLAN.md Phase 3: add one sentence noting the in-DB registry manifest
   now exists (this plan) and that Phase 3 should also write its serializer
   snapshots into it (flip `hasSerializerSection` to 1), which upgrades bootstrap
   with schema validation.
3. Optional, timebox half a day: `SlateDbBootstrapProbe` main taking store uri,
   path, and maxParallelism, printing discovered subtasks, their pins, the chosen
   cut, and each registry. Read-only. Operators get a dry run; the discovery tests
   get a debugging tool.

### Acceptance

- [ ] README section landed and cited; DESIGN-GAP-PLAN Phase 3 hook line landed.
- [ ] Probe (if built) makes no writes, provably (it never constructs a DbBuilder or
      WriteBatch).

---

## Traps

- Live refactors: check `git status` and main-source mtimes before building or
  editing; a broken compile with fresh mtimes belongs to another agent.
- The registry put must precede the memtable flush inside `checkpoint(...)`. A pin
  only sees flushed data; put after flush means every pin misses its own registry.
- Do not widen `flinkCheckpointIdOf` to savepoints; the orphan sweep uses it and
  must never delete a savepoint pin.
- Never delete or unpin anything under the bootstrap path. The new job's clones
  reference the old path's SSTs; the old directory is part of the new job's lineage.
- The old job must be dead before bootstrapping. Discovery under a live writer can
  pick different cuts on different subtasks. Reads do not fence, so nothing stops
  the mistake; the README warns, and that is all it can do.
- Operator hash equality requires `.uid()` on every stateful operator; SQL graphs
  should keep the same query text and compiled plan between A and B.
- Build/run mechanics: regenerate `cp.txt` after any pom change
  (`mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt`); run mains with
  `--enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native`;
  copy the `file:///` store uri and root-path idiom from an existing test instead of
  deriving it (TEST-PLAN.md §3 has the wording); quote `=`-carrying args in zsh; a
  dyld `UnsatisfiedLinkError` right after another JVM exit is transient, retry once.
- Serena line numbers are 0-based; this document's facts were read on 2026-08-16 and
  SIMPLIFICATION-PLAN execution moves code, so navigate by symbol.

## Non-goals

- Recovering operator state, source offsets, or timers, or making in-flight windows
  fire after a bootstrap. Gone by construction (fact 8).
- Bootstrapping pins written before Phase 1 existed, or a manual escape hatch that
  supplies stateIds by hand. The failure message names the reason instead.
- Coordination or fencing against a still-running old job.
- Serializer compatibility checks during bootstrap. They arrive when DESIGN-GAP-PLAN
  Phase 3 dual-writes snapshots into the registry (Phase 4 step 2 leaves the hook).
- Hand-forging `_metadata` or driving the state-processor-api; both verified dead
  ends (the API drives the sync backend path, which this backend does not implement).
- Anything about the manual `KeyedProcessFunction` route. That is
  `MANUAL-KEYED-FUNCTION-PLAN.md`.
