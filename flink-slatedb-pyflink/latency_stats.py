"""p50/p99/mean over the latency-*.csv files a bench run writes."""

import glob
import sys


def load(log_dir):
    samples = []
    for path in sorted(glob.glob("%s/latency-*.csv" % log_dir)):
        with open(path) as f:
            for line in f:
                line = line.strip()
                if line:
                    samples.append(float(line))
    return sorted(samples)


def pct(sorted_samples, p):
    if not sorted_samples:
        return float("nan")
    idx = min(len(sorted_samples) - 1, int(len(sorted_samples) * p))
    return sorted_samples[idx]


def main():
    log_dir = sys.argv[1]
    samples = load(log_dir)
    if not samples:
        print("no samples in", log_dir)
        return
    n = len(samples)
    mean = sum(samples) / n
    print(
        "n=%d mean=%.4f p50=%.4f p90=%.4f p99=%.4f max=%.4f"
        % (n, mean, pct(samples, 0.50), pct(samples, 0.90), pct(samples, 0.99), samples[-1])
    )


if __name__ == "__main__":
    main()
