"""Additional deployable online baselines for the replay (paper Section 6.2).

The main replay (replay.py) compares AdaPlace with fixed rules, static costing, the oracle and the
best fixed placement chosen in hindsight. This script adds online policies that, like AdaPlace,
learn from observed runtimes but use no hierarchical model:

  epsilon-greedy  per (scale factor, template) context, mean log runtime per placement; with
                  probability 0.1 a uniformly random gate-approved placement, otherwise the placement
                  with the lowest mean; untried contexts start from the static cost model.
  UCB             per context, lower confidence bound on mean log runtime,
                  mean - c * sqrt(2 ln n / n_a) with c = 0.25 (the noise scale AdaPlace assumes);
                  every placement in a context is tried once, in static-cost order, before the bound applies.
  explore-then-commit
                  a deployable stand-in for the best fixed placement: the first 50 queries alternate
                  between whole-query DuckDB and whole-query DataFusion (the two placements static
                  costing cannot tell apart); afterwards it commits to the one with the lower mean
                  observed runtime. The pilot queries count towards its latency.

All policies see the same 1,000-query streams (ten seeds) as replay.py, so their results are paired
with the policies in results/replay.json.

Usage:  python replay_baselines.py ../results/matrix_sf0.1.jsonl ../results/matrix_sf1.jsonl [out.json]
"""
import json
import math
import random
import statistics
import sys
from collections import defaultdict

import replay as R

STEPS, SEEDS = 1000, range(10)


class EpsGreedy:
    name = "epsilon-greedy (0.1)"

    def __init__(self, seed, eps=0.1):
        self.rng, self.eps = random.Random(10_000 + seed), eps
        self.s = defaultdict(lambda: [0.0, 0])  # (ctx, arm) -> [sum log t, n]

    def choose(self, ctx, arms, cost, key):
        if self.rng.random() < self.eps:
            return self.rng.choice(arms)
        tried = [a for a in arms if self.s[(ctx, a)][1]]
        if not tried:
            return min(arms, key=lambda a: cost[a])
        return min(tried, key=lambda a: self.s[(ctx, a)][0] / self.s[(ctx, a)][1])

    def update(self, ctx, arm, c, t):
        st = self.s[(ctx, arm)]
        st[0] += math.log(max(t, 1e-4))
        st[1] += 1


class UCB:
    name = "UCB (c = 0.25)"

    def __init__(self, c=0.25):
        self.c = c
        self.s = defaultdict(lambda: [0.0, 0])
        self.n = defaultdict(int)

    def choose(self, ctx, arms, cost, key):
        untried = [a for a in arms if not self.s[(ctx, a)][1]]
        if untried:
            return min(untried, key=lambda a: cost[a])
        n = self.n[ctx]
        return min(arms, key=lambda a: self.s[(ctx, a)][0] / self.s[(ctx, a)][1]
                   - self.c * math.sqrt(2 * math.log(n) / self.s[(ctx, a)][1]))

    def update(self, ctx, arm, c, t):
        st = self.s[(ctx, arm)]
        st[0] += math.log(max(t, 1e-4))
        st[1] += 1
        self.n[ctx] += 1


class ExploreThenCommit:
    name = "explore-then-commit (50)"

    def __init__(self, pilot=50):
        self.pilot, self.k = pilot, 0
        self.obs = {"duckdb": [], "datafusion": []}
        self.choice = None

    def choose(self, ctx, arms, cost, key):
        if self.k < self.pilot:
            return "duckdb" if self.k % 2 == 0 else "datafusion"
        if self.choice is None:
            self.choice = min(self.obs, key=lambda a: statistics.mean(self.obs[a]))
        return self.choice

    def update(self, ctx, arm, c, t):
        if self.k < self.pilot:
            self.obs[arm].append(t)
        self.k += 1


def main():
    paths = [p for p in sys.argv[1:] if p.endswith(".jsonl")]
    out_path = next((p for p in sys.argv[1:] if p.endswith(".json")), None)
    inst, _ = R.load(paths)
    runs, commits = [], []
    for s in SEEDS:
        etc = ExploreThenCommit()
        # the seven policies of replay.py first, in the same order, so their numbers match replay.json
        pols = R.policies_for(inst, s) + [EpsGreedy(s), UCB(), etc]
        runs.append(R.summarise(R.stream(inst, pols, STEPS, s)))
        commits.append(etc.choice)
    res = {"main": R.agg(runs),
           "per_seed_latency": {n: [r[n]["total_latency"] for r in runs] for n in runs[0]},
           "etc_commit": commits}
    for n, v in res["main"].items():
        print(f"{n:28} total={v['total_latency'][0]:8.1f} +/- {v['total_latency'][1]:5.1f}  "
              f"regret={v['total_regret'][0]:7.1f}  optimal={v['pct_optimal'][0]:5.1f}%")
    print("explore-then-commit chose:", commits)
    if out_path:
        json.dump(res, open(out_path, "w"), indent=1)


if __name__ == "__main__":
    main()
