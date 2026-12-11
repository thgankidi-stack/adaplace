"""Publication figures from results/replay.json (colour-blind-safe Okabe-Ito palette)."""
import json
import os
import statistics

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

R = json.load(open("../results/replay.json"))
OUT = "../paper/figures"
os.makedirs(OUT, exist_ok=True)
plt.rcParams.update({"font.size": 8, "font.family": "serif", "axes.spines.top": False, "axes.spines.right": False,
                     "figure.dpi": 300, "savefig.bbox": "tight"})
C = {"B1 no pushdown": "#999999", "B2 pg_lake rule": "#E69F00", "B3 static cost": "#56B4E9", "B4 oracle": "#000000",
     "AdaPlace": "#D55E00", "AdaPlace (no pooling)": "#CC79A7",
     "B5 best fixed (hindsight)": "#009E73"}

# Fig. 3 per-template mean latency
pt = R["per_template"]
pols = ["B1 no pushdown", "B2 pg_lake rule", "B3 static cost", "B5 best fixed (hindsight)", "AdaPlace", "B4 oracle"]
fig, axes = plt.subplots(1, 2, figsize=(7.2, 2.6), sharey=False)
for ax, sf in zip(axes, ("sf0.1", "sf1")):
    keys = [k for k in pt if k.startswith(sf + "/")]
    keys.sort(key=lambda k: int(k.split("/Q")[1]))
    w = 0.13
    for i, p in enumerate(pols):
        ax.bar([j + (i - 2.5) * w for j in range(len(keys))], [pt[k][p] for k in keys], w, label=p, color=C[p])
    ax.set_xticks(range(len(keys)), [k.split("/")[1] for k in keys])
    ax.set_yscale("log")
    ax.set_ylabel("mean latency (s, log)")
    ax.set_title(f"TPC-H SF {sf[2:]}")
fig.legend(*axes[0].get_legend_handles_labels(), fontsize=6, ncol=6, frameon=False, loc="lower center", bbox_to_anchor=(0.5, -0.06))
fig.savefig(f"{OUT}/fig3_latency_per_template.pdf")
fig.savefig(f"{OUT}/fig3_latency_per_template.png")

# Fig. 4 cumulative regret
fig, ax = plt.subplots(figsize=(3.5, 2.4))
for p, ys in R["regret_curves"].items():
    if p in ("B4 oracle",):
        continue
    ax.plot([i * 10 for i in range(len(ys))], ys, label=p, color=C[p], lw=1.2)
ax.set_yscale("symlog", linthresh=1)
ax.set_xlabel("queries executed")
ax.set_ylabel("cumulative regret (s)")
ax.legend(fontsize=6, frameon=False)
fig.savefig(f"{OUT}/fig4_regret.pdf")
fig.savefig(f"{OUT}/fig4_regret.png")

# Fig. 5 network simulation
net = R["network_sim"]
labs = list(net)
pols5 = ["B2 pg_lake rule", "B3 static cost", "B5 best fixed (hindsight)", "AdaPlace"]
fig, ax = plt.subplots(figsize=(3.5, 2.4))
w = 0.2
for i, p in enumerate(pols5):
    ax.bar([j + (i - 1.5) * w for j in range(len(labs))],
           [net[l][p]["total_latency"][0] / net[l]["B4 oracle"]["total_latency"][0] for l in labs], w,
           label=p, color=C[p])
ax.axhline(1.0, color="black", lw=0.6, ls=":")
ax.set_xticks(range(len(labs)), labs)
ax.set_yscale("log")
ax.set_ylabel("total latency / oracle (log)")
ax.set_xlabel("simulated inter-engine link")
ax.legend(fontsize=6, frameon=False, ncol=2, loc="upper center", bbox_to_anchor=(0.5, 1.25))
fig.savefig(f"{OUT}/fig5_network.pdf")
fig.savefig(f"{OUT}/fig5_network.png")

# Fig. 6 miscalibration
mis = R["miscalibration"]
Fs = list(mis)
fig, ax = plt.subplots(figsize=(3.5, 2.2))
for p in ("B3 static cost", "AdaPlace"):
    off = -0.08 if p.startswith("B3") else 0.08
    for j, f in enumerate(Fs):
        ys = mis[f]["per_seed_regret"][p]
        ax.scatter([j + off] * len(ys), ys, s=6, color=C[p], alpha=0.6, label=p if j == 0 else None)
        ax.plot([j + off - 0.06, j + off + 0.06], [statistics.median(ys)] * 2, color=C[p], lw=1.5)
b5 = R["main"]["B5 best fixed (hindsight)"]["total_regret"][0]
ax.axhline(b5, color=C["B5 best fixed (hindsight)"], ls="--", lw=1, label="B5 best fixed (cost-independent)")
ax.set_xticks(range(len(Fs)), [str(f) for f in Fs])
ax.set_xlabel("cost-coefficient miscalibration factor F (dots: 10 seeds; bar: median)")
ax.set_ylabel("total regret, 1000 queries (s)")
ax.set_yscale("log")
ax.legend(fontsize=6, frameon=False)
fig.savefig(f"{OUT}/fig6_miscalibration.pdf")
fig.savefig(f"{OUT}/fig6_miscalibration.png")
print("figures written")
