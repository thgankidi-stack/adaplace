"""RQ1/RQ2/RQ5 + robustness: trace-driven replay of placement policies over the measured matrix.

Every runtime a policy 'observes' is one of the repetitions actually measured for that
(query instance, arm) in run_matrix.py; nothing is synthesised except in the explicitly labelled
transfer-cost study (RQ5), which adds bytes_moved / bandwidth + per-transfer latency.
"""
import json
import math
import random
import statistics
import sys
from collections import defaultdict

import adaplace as A

NOPUSH = "sqlite<-duckdb[nopush]"
# Canonical arm order (enumeration order in adaplace.enumerate_arms); ties in estimated cost are broken
# by this order, i.e. DuckDB before DataFusion, as pg_lake would.
CANON = ["duckdb", "datafusion", "sqlite<-duckdb", "sqlite<-datafusion", "sqlite<-duckdb+sip", "sqlite<-datafusion+sip"]


def load(paths):
    inst = defaultdict(dict)  # (sf, template, k) -> arm -> record
    meta = []
    for p in paths:
        for line in open(p):
            r = json.loads(line)
            if r["kind"] == "meta":
                meta.append(r)
                continue
            if r["status"] == "error":
                continue
            timeout = next(m["timeout_s"] for m in meta if m["sf"] == r["sf"])
            r["obs"] = r["runtimes"] if r["status"] == "ok" else [timeout]
            r["med"] = r["median"]
            inst[(r["sf"], r["template"], r["inst"])][r["arm"]] = r
    return inst, meta


def arm_of(name):
    sip = name.endswith("+sip")
    base = name.replace("+sip", "").replace("[nopush]", "")
    root, _, lake = base.partition("<-")
    return A.Arm(root, lake or None, sip=sip, pushdown="[nopush]" not in name)


class Rule:
    """pg_lake rule over arm names."""
    name = "B2 pg_lake rule"

    def choose(self, ctx, arms, cost, key):
        lake_only = key[1] in ("Q1", "Q6", "Q12")
        return "duckdb" if lake_only else "sqlite<-duckdb"

    def update(self, *a):
        pass


class Fixed:
    def __init__(self, arm, name):
        self.arm, self.name = arm, name

    def choose(self, ctx, arms, cost, key):
        return self.arm

    def update(self, *a):
        pass


class Static:
    name = "B3 static cost"

    def choose(self, ctx, arms, cost, key):
        return min(arms, key=lambda a: (cost[a], CANON.index(a)))

    def update(self, *a):
        pass


class Oracle:
    name = "B4 oracle"

    def __init__(self, inst):
        self.inst = inst

    def choose(self, ctx, arms, cost, key):
        return min(arms, key=lambda a: self.inst[key][a]["med"])

    def update(self, *a):
        pass


class Ada:
    """Wraps adaplace.ThompsonPlacement over arm names."""

    def __init__(self, seed, pool=True, name="AdaPlace"):
        self.p = A.ThompsonPlacement(seed=seed, tau_arm=1.0 if pool else 1e-6)
        self.name = name
        self.pool = pool

    def choose(self, ctx, arms, cost, key):
        objs = {arm_of(a): a for a in arms}
        best = self.p.choose(ctx, list(objs), {o: cost[n] for o, n in objs.items()})
        return objs[best]

    def update(self, ctx, arm, c, t):
        self.p.update(ctx, arm_of(arm), c, t)


def stream(inst, policies, steps, seed, keys=None, penalty=None, cost_scale=None, warm=None):
    """Run each policy over the same random stream; returns per-policy lists of (latency, regret, optimal)."""
    rng = random.Random(seed)
    keys = keys or sorted(inst)
    seq = [rng.choice(keys) for _ in range(steps)]
    obs_rng = {p.name: random.Random(seed * 7 + i) for i, p in enumerate(policies)}
    out = {p.name: [] for p in policies}
    for key in seq:
        arms_all = inst[key]
        arms = sorted((a for a in arms_all if a != NOPUSH), key=lambda a: CANON.index(a))

        def t_of(a, r=None):
            rec = arms_all[a]
            base = (r.choice(rec["obs"]) if r else rec["med"])
            if penalty and rec["status"] == "ok":
                base += penalty(rec)
            return base

        best = min(t_of(a) for a in arms)
        cost = {a: arms_all[a]["est_cost"] * (cost_scale(a) if cost_scale else 1.0) for a in arms_all}
        ctx = (key[0], key[1])
        for p in policies:
            a = p.choose(ctx, arms if not isinstance(p, Fixed) else list(arms_all), cost, key)
            t = t_of(a, obs_rng[p.name])
            p.update(ctx, a, cost[a], t)
            out[p.name].append((t, t - best, t_of(a) <= best * 1.0 + 1e-12, a))
    return out


def summarise(out):
    s = {}
    for name, rows in out.items():
        lat = [r[0] for r in rows]
        reg = [r[1] for r in rows]
        s[name] = {"total_latency": sum(lat), "mean_latency": statistics.mean(lat), "total_regret": sum(reg),
                   "pct_optimal": 100 * sum(r[2] for r in rows) / len(rows)}
    return s


def best_fixed(inst):
    """B5: the single placement with the lowest total median runtime over all instances (hindsight)."""
    common = set.intersection(*(set(v) for v in inst.values())) - {NOPUSH}
    return min(sorted(common), key=lambda a: sum(v[a]["med"] for v in inst.values()))


def policies_for(inst, seed):
    return [Fixed(NOPUSH, "B1 no pushdown"), Rule(), Static(), Fixed(best_fixed(inst), "B5 best fixed (hindsight)"),
            Oracle(inst), Ada(seed), Ada(seed, pool=False, name="AdaPlace (no pooling)")]


def agg(runs):
    names = runs[0].keys()
    res = {}
    for n in names:
        res[n] = {k: (statistics.mean(r[n][k] for r in runs), statistics.pstdev(r[n][k] for r in runs))
                  for k in runs[0][n]}
    return res


def miscalibration_scale(factor, seed):
    """Draw one multiplier per root/sideways-key-passing class."""
    rng = random.Random(1000 + seed)
    scales = {}

    def scale(arm):
        key = arm.split("<-")[0]
        if arm.endswith("+sip"):
            key += "+sip"
        if "nopush" in arm:
            key += "np"
        if key not in scales:
            scales[key] = math.exp(rng.uniform(-math.log(factor), math.log(factor))) if factor > 1 else 1.0
        return scales[key]

    return scale


def main():
    inst, meta = load(sys.argv[1:])
    results = {"meta": meta, "n_instances": len(inst)}
    results["best_fixed_arm"] = best_fixed(inst)
    SEEDS = range(10)
    STEPS = 1000

    # RQ1/RQ2: main stream over all instances (both SFs)
    runs, curves = [], defaultdict(list)
    for s in SEEDS:
        out = stream(inst, policies_for(inst, s), STEPS, s)
        runs.append(summarise(out))
        for n, rows in out.items():
            acc, c = 0.0, []
            for r in rows:
                acc += r[1]
                c.append(acc)
            curves[n].append(c)
    results["main"] = agg(runs)
    results["main_per_seed_latency"] = {n: [r[n]["total_latency"] for r in runs] for n in runs[0]}
    results["regret_curves"] = {n: [statistics.mean(c[i] for c in cs) for i in range(0, STEPS, 10)] for n, cs in curves.items()}

    # choice breakdown of AdaPlace in last 200 steps (seed 0)
    out = stream(inst, policies_for(inst, 0), STEPS, 0)
    from collections import Counter
    results["choices_last200"] = {n: dict(Counter(r[3] for r in rows[-200:])) for n, rows in out.items()}

    # per-template mean latency (seed-averaged) for main table
    per_t = defaultdict(lambda: defaultdict(list))
    for s in SEEDS:
        out = stream(inst, policies_for(inst, s), STEPS, s)
        rng = random.Random(s)
        keys = sorted(inst)
        seq = [rng.choice(keys) for _ in range(STEPS)]
        for n, rows in out.items():
            for key, r in zip(seq, rows):
                per_t[(key[0], key[1])][n].append(r[0])
    results["per_template"] = {f"sf{k[0]:g}/{k[1]}": {n: statistics.mean(v) for n, v in d.items()} for k, d in sorted(per_t.items())}

    # Generalisation to unseen templates: learn on 6, then evaluate on Q14, Q19
    seen = [k for k in inst if k[1] not in ("Q14", "Q19")]
    unseen = [k for k in inst if k[1] in ("Q14", "Q19")]
    gen = []
    for s in SEEDS:
        pols = [Static(), Oracle(inst), Ada(s), Ada(s, pool=False, name="AdaPlace (no pooling)")]
        stream(inst, pols, 600, s, keys=seen)
        out = stream(inst, pols, 200, s + 100, keys=unseen)
        gen.append(summarise(out))
    results["generalisation_unseen"] = agg(gen)

    # Robustness to cost-model miscalibration (same factors for all compared policies).
    rob = {}
    for F in (1, 10, 100):
        rr = [
            summarise(stream(inst, [Static(), Oracle(inst), Ada(s)], STEPS, s,
                             cost_scale=miscalibration_scale(F, s)))
            for s in SEEDS
        ]
        rob[F] = agg(rr)
        rob[F]["per_seed_regret"] = {n: [x[n]["total_regret"] for x in rr] for n in rr[0]}
        rob[F]["per_seed_latency"] = {n: [x[n]["total_latency"] for x in rr] for n in rr[0]}
    results["miscalibration"] = rob

    # RQ5 (SIMULATION): network transfer cost between engines
    net = {}
    for label, gbps, rtt in (("local", None, 0), ("10Gbps", 10, 0.0005), ("1Gbps", 1, 0.001), ("100Mbps", 0.1, 0.02)):
        def pen(rec, gbps=gbps, rtt=rtt):
            if gbps is None:
                return 0.0
            tm = rec.get("timing", {})
            nfr = 1 if tm.get("moved_rows", 0) else 0
            return tm.get("moved_bytes", 0) * 8 / (gbps * 1e9) + rtt * nfr
        rr = [summarise(stream(inst, [Rule(), Static(), Fixed(best_fixed(inst), "B5 best fixed (hindsight)"), Oracle(inst), Ada(s)], STEPS, s, penalty=pen)) for s in SEEDS]
        net[label] = agg(rr)
    results["network_sim"] = net

    json.dump(results, open("../results/replay.json", "w"), indent=1, default=str)
    for k, v in results["main"].items():
        print(f"{k:26} total_lat={v['total_latency'][0]:9.2f}±{v['total_latency'][1]:6.2f}s  regret={v['total_regret'][0]:9.2f}  optimal={v['pct_optimal'][0]:5.1f}%")


if __name__ == "__main__":
    main()
