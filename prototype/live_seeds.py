"""Repeat the live validation of live_and_overhead.py on several new parameter streams.

Same three policies and settings; only the stream seed (templates and parameters) changes.
Usage: python live_seeds.py <data_dir> <out.json> [N] [seed ...]
"""
import json
import random
import sys
import warnings

warnings.filterwarnings("ignore")
import adaplace as A
from workload import T, instance


class AlwaysDataFusion:  # B5 from the replay (best fixed placement in hindsight)
    def choose(self, ctx, arms, costs, d=None):
        return next(a for a in arms if a.name == "datafusion")

    def update(self, *a):
        pass


data_dir, out = sys.argv[1], sys.argv[2]
N = int(sys.argv[3]) if len(sys.argv) > 3 else 200
seeds = [int(s) for s in sys.argv[4:]] or [1, 2, 3, 4, 5]
cat = A.Catalog(data_dir)
schema = cat.sqlglot_schema()
ex = A.Executor(cat, timeout_s=120)
for arm in (A.Arm("duckdb"), A.Arm("datafusion"), A.Arm("sqlite", "duckdb")):  # warm-up
    ex.execute(A.decompose(instance("Q6", random.Random(0)), cat), arm, schema)

res = {"n": N, "seeds": {}}
for seed in seeds:
    policies = {"static": A.StaticCost(), "adaplace": A.ThompsonPlacement(seed=7), "b5_datafusion": AlwaysDataFusion()}
    rng = random.Random(seed)
    stream = [(t, instance(t, rng)) for t in (rng.choice(list(T)) for _ in range(N))]
    live = {k: [] for k in policies}
    for step, (t, sql) in enumerate(stream):
        d = A.decompose(sql, cat)
        arms = [a for a in A.enumerate_arms(d, cat) if A.arm_feasible(d, a, cat, schema).ok]
        costs = {a: A.estimate_cost(d, a, cat) for a in arms}
        for name in random.Random(step).sample(list(policies), len(policies)):
            p = policies[name]
            a = p.choose((t, "live"), arms, costs)
            _, tm = ex.execute(d, a, schema)
            p.update((t, "live"), a, costs[a], tm["total"])
            live[name].append({"step": step, "template": t, "arm": a.name, "t": tm["total"]})
    res["seeds"][str(seed)] = live
    tot = {k: sum(r["t"] for r in v) for k, v in live.items()}
    print(f"seed {seed}: " + "  ".join(f"{k}={v:.2f}s" for k, v in tot.items())
          + f"  ada/static={tot['adaplace'] / tot['static']:.3f}  b5/static={tot['b5_datafusion'] / tot['static']:.3f}", flush=True)
    json.dump(res, open(out, "w"), indent=1)
