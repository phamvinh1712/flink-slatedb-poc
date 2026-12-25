"""Phase 3 step 1 driver: run rescale_fence_job.py at parallelism 2, cancel it mid-flight
via the REST API, rerun at 4 (also canceled mid-flight), then rerun at 1 to completion
against the SAME shard_root, and assert the final buffer state is complete.

    JAVA_HOME=<temurin17> python rescale_driver.py <shard_root> <log_dir> <fence_log> \
        [--num-keys N] [--children-per-key N] [--shards N]
"""

import argparse
import os
import subprocess
import sys
import time
import urllib.request

REST_PORT = 8091


def wait_for_job_id(proc, deadline):
    while time.time() < deadline:
        line = proc.stdout.readline()
        if not line:
            if proc.poll() is not None:
                return None
            continue
        print("  [job stdout]", line.rstrip())
        if line.startswith("job id "):
            return line.strip().split(" ", 2)[2]
    return None


def cancel_job(job_id):
    url = "http://localhost:%d/jobs/%s?mode=cancel" % (REST_PORT, job_id)
    req = urllib.request.Request(url, method="PATCH")
    urllib.request.urlopen(req, timeout=5)


def run_and_cancel(script_args, cancel_after):
    """Start the job, wait for it to report its job id, sleep cancel_after seconds so
    real work has landed, then cancel via REST and wait for the process to exit."""
    proc = subprocess.Popen(
        [sys.executable] + script_args,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1,
    )
    job_id = wait_for_job_id(proc, time.time() + 60)
    if job_id is None:
        proc.wait()
        raise RuntimeError("job never printed a job id (exited early?)")
    time.sleep(cancel_after)
    print("  cancelling job", job_id)
    cancel_job(job_id)
    for line in proc.stdout:
        print("  [job stdout]", line.rstrip())
    proc.wait()
    print("  cancel-run exit code:", proc.returncode)


def run_to_completion(script_args):
    proc = subprocess.run([sys.executable] + script_args, text=True)
    if proc.returncode != 0:
        raise RuntimeError("final run failed with exit code %d" % proc.returncode)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("shard_root")
    parser.add_argument("log_dir")
    parser.add_argument("fence_log")
    parser.add_argument("--num-keys", type=int, default=40)
    parser.add_argument("--children-per-key", type=int, default=200)
    parser.add_argument("--shards", type=int, default=8)
    parser.add_argument("--cancel-after", type=float, default=2.0)
    args = parser.parse_args()

    os.makedirs(args.shard_root, exist_ok=True)
    os.makedirs(args.log_dir, exist_ok=True)

    common = [
        "rescale_fence_job.py", args.shard_root, args.log_dir, args.fence_log,
        "--num-keys", str(args.num_keys), "--children-per-key", str(args.children_per_key),
        "--shards", str(args.shards), "--jitter", "0.02", "--rest-port", str(REST_PORT),
    ]

    print("=== run 1: parallelism 2, cancel mid-flight ===")
    run_and_cancel(common + ["--parallelism", "2"], args.cancel_after)

    print("=== run 2: parallelism 4, cancel mid-flight ===")
    run_and_cancel(common + ["--parallelism", "4"], args.cancel_after)

    print("=== run 3: parallelism 1, run to completion ===")
    run_to_completion(common + ["--parallelism", "1"])

    print("=== all runs done; shard_root:", args.shard_root, "===")


if __name__ == "__main__":
    main()
