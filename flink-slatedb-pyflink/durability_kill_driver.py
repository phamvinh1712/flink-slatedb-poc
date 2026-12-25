"""Phase 2 step 4: the durability leg needs a NON-GRACEFUL process kill, which has to
come from outside the process being killed. This driver launches failover_join_job.py
--mode durability (WriteOptions(await_durable=False)) as a subprocess, waits until a
chunk of writes have been attempted (tracked via --attempts-log), then SIGKILLs it --
no close(), no flush, no shutdown() -- and leaves the assertion (assert_failover.py
durability) to a separate process afterward, same "open, read, shutdown" lifecycle as
every other buffer-state check in this repo.

    JAVA_HOME=<temurin17> python durability_kill_driver.py <run_dir> [--kill-after-lines N]
"""

import argparse
import os
import signal
import subprocess
import sys
import time


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("run_dir")
    parser.add_argument("--num-keys", type=int, default=30)
    parser.add_argument("--children-per-key", type=int, default=20)
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--jitter", type=float, default=0.02)
    parser.add_argument("--kill-after-lines", type=int, default=200)
    parser.add_argument("--kill-deadline-s", type=float, default=60)
    args = parser.parse_args()

    shard_root = "%s/shards" % args.run_dir
    log_dir = "%s/logs" % args.run_dir
    marker_dir = "%s/markers" % args.run_dir
    attempts_log = "%s/attempts.log" % args.run_dir
    for d in (shard_root, log_dir, marker_dir):
        os.makedirs(d, exist_ok=True)
    open(attempts_log, "w").close()

    cmd = [
        sys.executable, "failover_join_job.py", shard_root, log_dir, marker_dir,
        "--mode", "durability",
        "--no-durable",
        "--num-keys", str(args.num_keys),
        "--children-per-key", str(args.children_per_key),
        "--shards", str(args.shards),
        "--jitter", str(args.jitter),
        "--attempts-log", attempts_log,
        "--restart-attempts", "0",
    ]
    env = dict(os.environ)
    # New session so the JVM and its spawned Python-worker subprocesses (execution-mode
    # =process runs the actual async_invoke code in a child, not the driver) share one
    # process group -- SIGKILL to the group is what makes this genuinely non-graceful.
    # Killing only the driver PID could leave the worker process (and any in-flight
    # SlateDB writes it's mid-issuing) to run to completion on its own.
    proc = subprocess.Popen(
        cmd, cwd=os.path.dirname(os.path.abspath(__file__)), env=env, start_new_session=True
    )
    print("launched pid", proc.pid)

    deadline = time.time() + args.kill_deadline_s
    lines = 0
    while time.time() < deadline:
        if proc.poll() is not None:
            print("process exited on its own (rc=%s) before reaching the kill threshold -- "
                  "workload finished faster than the kill target; rerun with a larger "
                  "--num-keys/--children-per-key or a smaller --kill-after-lines" % proc.returncode)
            sys.exit(2)
        try:
            with open(attempts_log) as f:
                lines = sum(1 for _ in f)
        except FileNotFoundError:
            lines = 0
        if lines >= args.kill_after_lines:
            break
        time.sleep(0.05)
    else:
        print("deadline reached before %d attempted writes (saw %d); killing anyway" % (args.kill_after_lines, lines))

    print("attempted writes at kill time:", lines)
    pgid = os.getpgid(proc.pid)
    os.killpg(pgid, signal.SIGKILL)
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        pass
    print("killed process group %d (SIGKILL, no graceful shutdown)" % pgid)

    print("shard_root=%s attempts_log=%s" % (shard_root, attempts_log))


if __name__ == "__main__":
    main()
