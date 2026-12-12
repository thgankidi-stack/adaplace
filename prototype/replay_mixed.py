"""Replay the new placement mix: half original SF 1 instances and half range joins."""
import argparse
import json
from statistics import median

from replay import Ada, Fixed, Oracle, Static, agg, load, miscalibration_scale, stream, summarise
from robustness_controls import VectorizedStatic


class TemplateAda(Ada):
    """Use the original template-level context for every range width."""

    def choose(self, ctx, arms, costs, key):
        return super().choose(self.template_context(ctx), arms, costs, key)

    def update(self, ctx, arm, cost, runtime):
        super().update(self.template_context(ctx), arm, cost, runtime)

    @staticmethod
    def template_context(ctx):
        return (ctx[0], ctx[1].split("/")[0])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output")
    parser.add_argument("matrix")
    parser.add_argument("range_join")
    args = parser.parse_args()
    instances, _ = load([args.matrix])
    originals = sorted(instances)
    with open(args.range_join, encoding="utf-8") as source:
        cases = sorted(json.load(source)["cases"], key=lambda c: (c["width"], c["start"]))
    ranges = []
    for index, case in enumerate(cases):
        key = (1.0, f"range-join/{case['width']}", index)
        ranges.append(key)
        instances[key] = {
            arm: {"obs": [t["total"] for t in timings], "med": median(t["total"] for t in timings),
                  "status": "ok", "est_cost": case["estimated_costs"][arm]}
            for arm, timings in case["timings"].items()
        }
    # Repeat the keys to give the two measured pools equal probability under stream's uniform draw.
    keys = originals * len(ranges) + ranges * len(originals)
    results = {}
    for factor in (1, 10, 100):
        runs = []
        for seed in range(10):
            policies = [Static(), Oracle(instances), TemplateAda(seed), VectorizedStatic(),
                        Fixed("duckdb", "Always DuckDB"), Fixed("datafusion", "Always DataFusion"),
                        Ada(seed, name="AdaPlace with range context")]
            runs.append(summarise(stream(instances, policies, 1000, seed, keys=keys,
                                         cost_scale=miscalibration_scale(factor, seed))))
        results[factor] = agg(runs)
        for name, summary in results[factor].items():
            summary["worst_seed_regret"] = max(run[name]["total_regret"] for run in runs)
    with open(args.output, "w", encoding="utf-8") as output:
        json.dump(results, output, indent=2)
        output.write("\n")


if __name__ == "__main__":
    main()
