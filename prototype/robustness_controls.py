"""Replay fixed and restricted placement controls on the published robustness streams."""
import argparse
import json

from replay import Ada, Fixed, Oracle, Static, agg, load, miscalibration_scale, stream, summarise


class VectorizedStatic(Static):
    name = "Static, whole-query vectorized only"

    def choose(self, ctx, arms, cost, key):
        return super().choose(ctx, [arm for arm in arms if arm in ("duckdb", "datafusion")], cost, key)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output")
    parser.add_argument("matrices", nargs="+")
    args = parser.parse_args()
    instances, _ = load(args.matrices)
    results = {}
    for factor in (1, 10, 100):
        runs = []
        for seed in range(10):
            policies = [
                Static(), Oracle(instances), Ada(seed),
                Fixed("duckdb", "Always DuckDB"),
                Fixed("datafusion", "Always DataFusion"),
                VectorizedStatic(),
            ]
            runs.append(summarise(stream(instances, policies, 1000, seed,
                                         cost_scale=miscalibration_scale(factor, seed))))
        summary = agg(runs)
        for name in summary:
            regrets = [run[name]["total_regret"] for run in runs]
            summary[name]["per_seed_regret"] = regrets
            summary[name]["worst_seed_regret"] = max(regrets)
        results[factor] = summary
    with open(args.output, "w", encoding="utf-8") as file:
        json.dump(results, file, indent=2)
        file.write("\n")


if __name__ == "__main__":
    main()
