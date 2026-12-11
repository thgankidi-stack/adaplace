"""RQ4 optimizer overhead + live end-to-end validation (no replay): AdaPlace and the static cost
policy each execute a fresh stream of query instances (parameters not in the measurement matrix)."""
import json
import random
import statistics
import sys
import time
import warnings

warnings.filterwarnings("ignore")
import adaplace as A
from workload import T, instance

data_dir, out = sys.argv[1], sys.argv[2]
N = int(sys.argv[3]) if len(sys.argv) > 3 else 200
cat = A.Catalog(data_dir)
schema = cat.sqlglot_schema()
res = {}

# ---- RQ4: overhead per query (decompose + gate all arms + cost all arms + policy choice) -----------
pol = A.ThompsonPlacement(seed=0)
for i in range(1000):  # pre-load the model with 1000 synthetic observations so choose() pays posterior cost
    pol.update(("ctx", i % 16), A.Arm("duckdb"), 1e6, 0.05)
rng = random.Random(99)
phase = {"decompose": [], "gate": [], "cost": [], "choose": [], "total": []}
for _ in range(20):
    for t in T:
        sql = instance(t, rng)
        t0 = time.perf_counter(); d = A.decompose(sql, cat); t1 = time.perf_counter()
        arms = [a for a in A.enumerate_arms(d, cat) if A.arm_feasible(d, a, cat, schema).ok]; t2 = time.perf_counter()
        costs = {a: A.estimate_cost(d, a, cat) for a in arms}; t3 = time.perf_counter()
        pol.choose(("ctx", 1), arms, costs); t4 = time.perf_counter()
        for k, v in zip(phase, (t1 - t0, t2 - t1, t3 - t2, t4 - t3, t4 - t0)):
            phase[k].append(v * 1000)
res["overhead_ms"] = {k: {"median": statistics.median(v), "p95": sorted(v)[int(0.95 * len(v))]} for k, v in phase.items()}
print("overhead ms", json.dumps(res["overhead_ms"]))

# ---- Live validation ------------------------------------------------------------------------------
ex = A.Executor(cat, timeout_s=120)
for arm in (A.Arm("duckdb"), A.Arm("datafusion"), A.Arm("sqlite", "duckdb")):  # warm-up
    ex.execute(A.decompose(instance("Q6", random.Random(0)), cat), arm, schema)
class AlwaysDataFusion:  # B5 from the replay (best fixed placement in hindsight)
    def choose(self, ctx, arms, costs, d=None):
        return next(a for a in arms if a.name == "datafusion")

    def update(self, *a):
        pass


policies = {"static": A.StaticCost(), "adaplace": A.ThompsonPlacement(seed=7), "b5_datafusion": AlwaysDataFusion()}
rng = random.Random(4242)  # different seed from the matrix (2026): unseen parameter instances
stream = [(t, instance(t, rng)) for t in (rng.choice(list(T)) for _ in range(N))]
live = {k: [] for k in policies}
for step, (t, sql) in enumerate(stream):
    d = A.decompose(sql, cat)
    arms = [a for a in A.enumerate_arms(d, cat) if A.arm_feasible(d, a, cat, schema).ok]
    costs = {a: A.estimate_cost(d, a, cat) for a in arms}
    for name in random.Random(step).sample(list(policies), len(policies)):  # alternate execution order
        p = policies[name]
        a = p.choose((t, "live"), arms, costs)
        _, tm = ex.execute(d, a, schema)
        p.update((t, "live"), a, costs[a], tm["total"])
        live[name].append({"step": step, "template": t, "arm": a.name, "t": tm["total"]})
res["live"] = live
for k, v in live.items():
    ts = [r["t"] for r in v]
    print(f"live {k:9} total={sum(ts):8.2f}s mean={statistics.mean(ts)*1000:7.1f}ms "
          f"last-half total={sum(ts[N//2:]):7.2f}s")
json.dump(res, open(out, "w"), indent=1)
