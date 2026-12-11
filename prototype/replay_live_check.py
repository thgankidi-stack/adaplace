"""Replay prediction for the live validation run (paper Section 6.6).

Replays 200 queries drawn from the SF 0.1 measurement matrix for ten seeds and prints the mean
total latency of each policy, plus the AdaPlace/static and B5/static ratios that the paper
compares with the live run in results/live_overhead.json.

Usage:  python replay_live_check.py ../results/matrix_sf0.1.jsonl
"""
import statistics
import sys

import replay as R


def main():
    inst, _ = R.load(sys.argv[1:] or ["../results/matrix_sf0.1.jsonl"])
    totals = {}
    for seed in range(10):
        out = R.stream(inst, R.policies_for(inst, seed), 200, seed)
        for name, rows in out.items():
            totals.setdefault(name, []).append(sum(r[0] for r in rows))
    for name, v in totals.items():
        print(f"{name:28} {statistics.mean(v):7.2f} s  +/- {statistics.pstdev(v):.2f}")
    m = {n: statistics.mean(v) for n, v in totals.items()}
    print(f"AdaPlace/static {m['AdaPlace'] / m['B3 static cost']:.3f}   "
          f"B5/static {m['B5 best fixed (hindsight)'] / m['B3 static cost']:.3f}")


if __name__ == "__main__":
    main()
