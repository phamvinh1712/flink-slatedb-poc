# flink-slatedb-pyflink

PyFlink side of the SlateDB join PoC. Full design and phase plan:
`../flink-slatedb-backend/PYFLINK-JOIN-PLAN.md`. Measured numbers from the
async-vs-`KeyedCoProcessFunction` comparison and the join's cost curves: `FINDINGS.md`.

## Setup

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
export JAVA_HOME=/Users/vinh.pham/Library/Java/JavaVirtualMachines/temurin-17.0.15/Contents/Home
```

Java 17 is mandatory. The machine's default `java` is Temurin 25, which Flink 2.3
rejects with an error that looks unrelated to the Java version. Temurin 17.0.15 is
installed at the path above; point `JAVA_HOME` at it before running anything.

### Why the venv has to be native arm64, and beam builds from source

`apache-beam` (a transitive dependency of `apache-flink==2.3.0`) has no macOS arm64
wheel in the version range Flink needs (arm64 wheels for beam start at 2.70.0+), and
`slatedb` has no macOS x86_64 wheel at any version. There is no single architecture
with prebuilt wheels for both, on this platform, at these versions. The fix is to
build `apache-beam` from source natively on arm64 rather than switch architectures:

```bash
pip install "setuptools<81" "wheel>=0.36.0" grpcio-tools==1.62.1 mypy-protobuf==3.5.0 \
  distlib==0.3.7 "numpy>=1.14.3,<2.2.0" "cython>=3.0,<4" "pyyaml>=3.12,<7.0.0" \
  "jinja2>=2.7.1,<4.0.0" yapf==0.29.0
pip install --no-build-isolation apache-beam==2.61.0
```

`setuptools<81` matters: beam's `setup.py` imports `pkg_resources` directly, which
setuptools 81+ removed. Pinning below 81 and installing `--no-build-isolation` makes
pip reuse the venv's own setuptools during the build instead of creating an isolated
build environment with an unpinned (and therefore too-new) one.

Installed versions in this venv: `apache-beam 2.61.0`, `apache-flink 2.3.0`,
`apache-flink-libraries 2.3.0`, `slatedb 0.14.1`, all native arm64.

## Running

```bash
python probe_primitives.py   # 15 SlateDB primitive checks, no Flink
python hello_async.py         # minimal AsyncFunction job, no SlateDB
```

Both need `JAVA_HOME` set as above.

Any job that runs Python code inside the Flink worker (as opposed to the driver)
needs two config settings pointing at the venv interpreter, or `import slatedb`
fails inside the harness with a stack trace that points nowhere useful:

```python
config.set_string("python.executable", sys.executable)
config.set_string("python.client.executable", sys.executable)
```

`AsyncFunction` requires `python.execution-mode=process` (the default); thread mode
raises outright.

## Checkpoint behavior of the async-wait operator

Plain Python process operators hand every record to `process_element` before a
checkpoint barrier passes (`AbstractPythonFunctionOperator.prepareSnapshotPreBarrier`
calls `invokeFinishBundle()`), but that says nothing about in-flight async work,
since `AsyncFunction`'s harness is a different operator. Two things it could do at a
checkpoint: drain in-flight `async_invoke` calls before letting the barrier through,
or snapshot the pending queue as operator state and re-invoke on restore, the way
Java's classic `AsyncWaitOperator` does.

**It drains.** Confirmed two ways:

1. Code reading. `AsyncOperation.finish()`
   (`pyflink/fn_execution/datastream/process/async_function/operation.py:381-388`) is
   called from Beam's `finish_bundle`, which is what `invokeFinishBundle()` triggers
   before a checkpoint barrier. It loops:
   ```python
   def _wait_for_in_flight_inputs_finished(self):
       while not self._queue.is_empty():
           self._queue.wait_for_in_flight_elements_processed()
   ```
   `wait_for_in_flight_elements_processed` (`queue.py:343-346`) genuinely blocks on a
   condition variable until `_number_of_pending_entries` drops to zero. There is no
   serialization of pending queue entries into operator state anywhere in the module,
   and inspecting the bundled `flink-dist-2.3.0.jar` turns up no Python-specific
   `AsyncWaitOperator` class — the classic Java one exists in the jar but isn't part
   of this path.
2. Empirical: `hello_async.py` runs a job where one record's `async_invoke` sleeps 4
   seconds while checkpointing is enabled at a 300 ms interval, then polls
   `/jobs/<id>/checkpoints` on the REST API. The one checkpoint that gets triggered is
   caught `IN_PROGRESS` for the full sleep and only completes ~0.1-0.2s after the
   sleeping coroutine returns — never while it's still in flight.

Consequence for the join design: checkpoint duration inherits the slowest same-key
chain (§3e of the plan), not the slowest single record. A hot-key burst can stretch a
checkpoint; Phase 2's timeout leg and Phase 4's durable-floor measurement both build
on this.
