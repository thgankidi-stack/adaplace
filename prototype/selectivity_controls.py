"""Compare against a frozen movement rule on fresh range widths and varying workload shares."""
import argparse
import json
from math import gcd
from statistics import median

from replay import Ada, Fixed, Oracle, Static, agg, load, miscalibration_scale, stream, summarise
from replay_mixed import TemplateAda
from robustness_controls import VectorizedStatic


def movement_baseline(width, stats):
    """Both placements move one key per row. Assume uniform density in the order-key domain."""
    span = stats["last_order_key"] - stats["first_order_key"] + 1
    estimated_order_rows = width * stats["orders"] / span
    return "sqlite<-datafusion" if estimated_order_rows < stats["customers"] else "datafusion"


class MovementRule:
    name = "Estimated movement rule"

    def __init__(self, arms_by_key):
        self.arms_by_key = arms_by_key

    def choose(self, ctx, arms, cost, key):
        return self.arms_by_key.get(key, "datafusion")

    def update(self, *args):
        pass


def run(args):
    instances, _ = load([args.matrix])
    originals = sorted(instances)
    with open(args.validation, encoding="utf-8") as source:
        data = json.load(source)
    ranges, rule_arms, rows = [], {}, []
    for index, case in enumerate(sorted(data["cases"], key=lambda c: (c["width"], c["start"]))):
        key = (1.0, f"range-join/{case['width']}", index)
        ranges.append(key)
        instances[key] = {
            arm: {"obs": [t["total"] for t in timings],
                  "med": median(t["total"] for t in timings),
                  "status": "ok", "est_cost": case["estimated_costs"][arm]}
            for arm, timings in case["timings"].items()
        }
        choice = movement_baseline(case["width"], data["movement_stats"])
        rule_arms[key] = choice
        oracle = min(instances[key], key=lambda arm: instances[key][arm]["med"])
        rows.append({"start": case["start"], "width": case["width"], "matched_rows": case["result"]["n"],
                     "rule": choice, "oracle": oracle,
                     "rule_seconds": instances[key][choice]["med"],
                     "oracle_seconds": instances[key][oracle]["med"]})
    results = {}
    for share in (10, 50, 90):
        left, right = len(ranges) * (100 - share), len(originals) * share
        divisor = gcd(left, right)
        keys = originals * (left // divisor) + ranges * (right // divisor)
        results[share] = {}
        for factor in (1, 100):
            runs = []
            for seed in range(10):
                policies = [MovementRule(rule_arms), Static(), VectorizedStatic(),
                            Fixed("datafusion", "Always DataFusion"), Oracle(instances),
                            TemplateAda(seed), Ada(seed, name="AdaPlace with range context")]
                runs.append(summarise(stream(instances, policies, 1000, seed, keys=keys,
                                             cost_scale=miscalibration_scale(factor, seed))))
            result = agg(runs)
            for name in result:
                result[name]["worst_seed_regret"] = max(row[name]["total_regret"] for row in runs)
            reference = "Estimated movement rule"
            adaptive = "AdaPlace with range context"
            result["adaptive_minus_rule_per_seed"] = [
                row[adaptive]["total_latency"] - row[reference]["total_latency"] for row in runs
            ]
            results[share][factor] = result
    with open(args.output, "w", encoding="utf-8") as output:
        json.dump({"cases": rows, "stream_sensitivity": results}, output, indent=2)
        output.write("\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output")
    parser.add_argument("matrix")
    parser.add_argument("validation")
    run(parser.parse_args())
