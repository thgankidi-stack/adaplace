"""Measure an orders-range/customer join where the two movement directions can trade off."""
import argparse
import json
import platform
import random
from statistics import median

import adaplace as A

WIDTHS = (32, 512, 8192, 131072, 1048576)
STARTS = (1, 400001, 800001, 1200001, 1600001, 2000001)
FOLLOWUP_WIDTHS = (196608, 327680, 458752, 589824, 720896, 851968)
FOLLOWUP_STARTS = (200001, 600001, 1000001, 1400001)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data_dir", help="AdaPlace SF 1 data from gen_data.py")
    parser.add_argument("output")
    parser.add_argument("--near-crossover", action="store_true", help="measure the fresh interval grid")
    args = parser.parse_args()
    cat = A.Catalog(args.data_dir)
    if cat.tables["orders"].rows != 1_500_000 or cat.tables["customer"].rows != 150_000:
        parser.error("expected the SF 1 orders and customer tables")
    schema = cat.sqlglot_schema()
    executor = A.Executor(cat)
    rng = random.Random(2026)
    starts, widths = (FOLLOWUP_STARTS, FOLLOWUP_WIDTHS) if args.near_crossover else (STARTS, WIDTHS)
    cases = [(start, width) for start in starts for width in widths]
    order_keys = cat.tables["orders"].stats["o_orderkey"]
    movement_stats = {
        "orders": cat.tables["orders"].rows,
        "customers": cat.tables["customer"].rows,
        "first_order_key": order_keys["min"],
        "last_order_key": order_keys["max"],
    }
    rng.shuffle(cases)
    observations = []
    for start, width in cases:
        sql = ("SELECT COUNT(*) AS n, SUM(c.c_custkey) AS customer_key_sum "
               "FROM orders AS o JOIN customer AS c ON o.o_custkey = c.c_custkey "
               f"WHERE o.o_orderkey >= {start} AND o.o_orderkey < {start + width}")
        query = A.decompose(sql, cat)
        arms = [arm for arm in A.enumerate_arms(query, cat)
                if A.arm_feasible(query, arm, cat, schema).ok]
        if len(arms) != 4:
            raise ValueError(f"expected four gate-approved placements, got {arms}")
        timings = {arm.name: [] for arm in arms}
        expected = None
        for trial in range(4):
            rng.shuffle(arms)
            for arm in arms:
                table, timing = executor.execute(query, arm, schema)
                result = table.to_pylist()[0]
                if expected is None:
                    expected = result
                if result != expected:
                    raise ValueError(f"result mismatch for {(start, width, arm.name)}")
                if trial:
                    timings[arm.name].append(timing)
        observations.append({"start": start, "width": width, "sql": sql,
                             "result": {name: int(value) for name, value in expected.items()},
                             "estimated_costs": {arm.name: A.estimate_cost(query, arm, cat) for arm in arms},
                             "timings": timings})
        print(start, width, {arm: round(median(t["total"] for t in repeats), 4)
                             for arm, repeats in timings.items()}, flush=True)
    with open(args.output, "w", encoding="utf-8") as output:
        json.dump({"platform": platform.platform(), "python": platform.python_version(),
                   "duckdb": A.duckdb.__version__, "datafusion": A.datafusion.__version__,
                   "sqlite": A.sqlite3.sqlite_version, "sqlglot": A.sqlglot.__version__,
                   "executor_threads": executor.threads, "movement_stats": movement_stats,
                   "cases": observations}, output, indent=2)
        output.write("\n")


if __name__ == "__main__":
    main()
