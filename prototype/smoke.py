import random, sys, time
from adaplace import *
from workload import T, instance, ORDERED
cat = Catalog(sys.argv[1]); schema = cat.sqlglot_schema(); ex = Executor(cat, timeout_s=float(sys.argv[2]))
r = random.Random(1)
for q in T:
    sql = instance(q, r); d = decompose(sql, cat)
    arms = enumerate_arms(d, cat) + [Arm("sqlite", "duckdb", pushdown=False)]
    ref = None
    for a in arms:
        try:
            res, tm = ex.execute(d, a, schema)
            n = normalise(res, q in ORDERED)
            ok = "ref" if ref is None else ("OK" if n == ref else "MISMATCH")
            ref = ref or n
            print(f"{q:4} {a.name:28} cost={estimate_cost(d,a,cat):12.3g} t={tm['total']:7.3f}s moved={tm['moved_rows']:8d} rows={res.num_rows:3d} {ok}")
        except Timeout:
            print(f"{q:4} {a.name:28} TIMEOUT")
        except Exception as e:
            print(f"{q:4} {a.name:28} ERROR {type(e).__name__}: {str(e)[:150]}")
