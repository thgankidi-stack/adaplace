# AdaPlace: capability-gated, feedback-driven fragment placement across heterogeneous engines

This repository holds the prototype, workload, raw measurements and analysis scripts for the paper

> T. Gankidi. *Capability-gated, feedback-driven fragment placement for adaptive query optimization across heterogeneous data engines.* Research manuscript, 2026.

Archived releases on Zenodo:

- Code, v1.1: https://doi.org/10.5281/zenodo.25107691 (v1.0: https://doi.org/10.5281/zenodo.25102757)
- Measurements and results, v1.1: https://doi.org/10.5281/zenodo.25107608 (v1.0: https://doi.org/10.5281/zenodo.25102361)

AdaPlace decides which engine runs which part of a query. A capability gate screens fragments for known translation hazards and repairs or rejects some of them. A cross-engine cost model ranks the remaining placements, and hierarchical Thompson sampling corrects the model from measured runtimes. The prototype runs over SQLite (the operational row store), DuckDB and Apache DataFusion, with lake tables in Parquet.

## Online Resource 1

*Distributed and Parallel Databases*. Thirupathi Gankidi, Independent Researcher, Austin, TX, USA. Correspondence: thgankidi@gmail.com. The article title appears above.

**Caption for ESM_1.zip.** Measurement logs, replay scripts and results for the range-join experiments (Tables 12–14) and the fixed and restricted robustness controls.

From the extracted ZIP, install the dependencies in `requirements.txt` and run the range-join and robustness commands below from `prototype/`. The included logs suffice for the replays. To collect new range-join timings, first run `python gen_data.py 1`. The PostgreSQL TPC-H checker is also included.

The broader repository workflow below requires the full [experiment checkout](https://github.com/thgankidi-stack/adaplace/tree/97451f0de616ef3a32f9920e1e7acbd61cd954ac) for `figures.py`, `replay_baselines.py`, `divergence_suite.py`, `check_pg_expected.py`, `smoke.py`, `run_matrix.py`, `live_and_overhead.py`, `live_seeds.py`, and `replay_live_check.py`.

## Layout

| Path | Contents |
|---|---|
| `prototype/adaplace.py` | Core: catalogue and statistics, decomposition into fragments, placement enumeration, capability gate (rules R1–R7), cost model, Thompson sampling, executor |
| `prototype/workload.py` | The eight TPC-H-derived templates and their parameter generator |
| `prototype/gen_data.py` | Generates TPC-H data with DuckDB's dbgen and splits it into a SQLite operational tier and a Parquet lake tier |
| `prototype/run_matrix.py` | Executes every placement of every query instance (the measurement matrix) |
| `prototype/replay.py` | Replays the policies over the measured matrix (RQ1, RQ2, robustness, RQ5 simulation) |
| `prototype/live_and_overhead.py` | Live run on fresh query instances, and the placement overhead (RQ4) |
| `prototype/live_seeds.py` | Live run repeated on further query streams (Section 6.6) |
| `prototype/replay_live_check.py` | Replay prediction compared with the live run (Section 6.6) |
| `prototype/replay_baselines.py` | Deployable online baselines (epsilon-greedy, UCB, explore-then-commit) on the replay streams (Section 6.2) |
| `prototype/check_pg_tpch.py` | Runs all 104 query instances on PostgreSQL with TPC-H DECIMAL types and compares with the matrix (Section 6.5) |
| `prototype/divergence_suite.py` | The 30-case suite of PostgreSQL divergences, run naively and through the gate (RQ3) |
| `prototype/check_pg_expected.py` | Runs the 30 cases on a PostgreSQL server and checks the expected values |
| `prototype/figures.py` | Draws Figures 2–5 from `results/replay.json` |
| `prototype/smoke.py` | Quick check that every placement of every template returns the same result |
| `results/` | Raw outputs used in the paper (see below) |
| `notes/code_study.md`, `notes/repo_commits.txt` | Notes from the source-level analysis in Section 3, with the commits studied |

## Results and where they appear in the paper

| File | Paper |
|---|---|
| `results/matrix_sf0.1.jsonl`, `results/matrix_sf1.jsonl` (and `.log`) | Every measured placement run: the input to all replay results |
| `results/replay.json` | Table 7 (upper part), Table 11, Figures 2–5, and the numbers in Sections 6.2–6.4 and 6.7 |
| `results/live_overhead.json` | Table 10 and the live run in Section 6.6 |
| `results/live_seeds.json` | The five further live streams in Section 6.6 |
| `results/divergence.jsonl` | Tables 8 and 9 |
| `results/divergence_pg18.txt` | The check of the suite's expected values on PostgreSQL 18.7 (Section 7.4) |
| `results/replay_baselines.json` | Deployable online baselines, Table 7 (lower part) |
| `results/tpch_pg18.txt` | All 104 TPC-H instances on PostgreSQL 18.7 with DECIMAL types (Section 6.5) |

`figures.py` writes `paper/figures/`. Its file names map to the paper as follows: `fig3_latency_per_template` is Figure 2, `fig4_regret` is Figure 3, `fig6_miscalibration` is Figure 4 and `fig5_network` is Figure 5. Figure 1, the architecture diagram, is drawn in the paper's LaTeX source.

## Setup

The results were produced with Python 3.14.5 on Windows 11 (Intel Core i5-10310U, 16 GB RAM).

```
python -m venv .venv
.venv/bin/pip install -r requirements.txt      # on Windows: .venv\Scripts\pip
```

## Reproducing

Run the scripts from `prototype/`. Paths are relative to that folder.

Re-derive every replay result from the shipped measurements (about one minute). The replay is seeded, so it reproduces `results/replay.json` exactly:

```
cd prototype
python replay.py ../results/matrix_sf0.1.jsonl ../results/matrix_sf1.jsonl
python figures.py
```

Replay the fixed and restricted robustness controls used in the revised manuscript:

```
python robustness_controls.py ../results/robustness_controls.json ../results/matrix_sf0.1.jsonl ../results/matrix_sf1.jsonl
```

The controls reuse the published measurement matrix and cost-distortion streams. The
existing replay remains the source for the original figures and archived aggregates.

Reproduce the follow-up range-join measurements and the mixed-workload replay:

```bash
python selective_join.py ../data/sf1 ../results/selective_join.json
python replay_mixed.py ../results/mixed_replay.json ../results/matrix_sf1.jsonl ../results/selective_join.json
```

Generate the SF 1 data first using the commands below. The range-join measurements use one
machine and vary only the key interval while comparing all four approved placements. The
mixed replay combines the original SF 1 matrix with the measured range-join matrix.
The published Zenodo v1.1 snapshot predates these follow-up experiments and the fixed
and restricted robustness controls.

Test the frozen movement-only rule on the additional range widths near the crossover
and replay different range-join shares (10%, 50%, and 90%):

```bash
python selective_join.py ../data/sf1 ../results/crossover_validation.json --near-crossover
python selectivity_controls.py ../results/selectivity_controls.json ../results/matrix_sf1.jsonl ../results/crossover_validation.json
```

This is a fresh interval grid for the same join shape, not a held-out query template.
The rule uses the order-key span and relation cardinalities, selects the direction with
fewer estimated moved rows, and uses fixed DataFusion for the other SF 1 templates.
The diagnostic replays share query streams and report paired seed-level differences.

Re-run the divergence suite (seconds; it needs no data):

```
python divergence_suite.py ../results/divergence.jsonl
```

Re-measure from scratch. Runtimes depend on the machine, so absolute numbers will differ from the paper:

```
python gen_data.py 0.1 1                                   # writes ../data/sf0.1 and ../data/sf1 (about 380 MB)
python smoke.py ../data/sf0.1 120
python run_matrix.py ../data/sf0.1 ../results/matrix_sf0.1.jsonl 8 120
python run_matrix.py ../data/sf1   ../results/matrix_sf1.jsonl   5 120
python live_and_overhead.py ../data/sf0.1 ../results/live_overhead.json 200
python live_seeds.py ../data/sf0.1 ../results/live_seeds.json 200 1 2 3 4 5
```

`run_matrix.py` resumes from records already present in its output file. For a fresh matrix use a new output filename, so you can preserve the shipped measurements.

The replay prediction that Section 6.6 compares with the live run (200 queries at SF 0.1, ten seeds) comes from the shipped matrix:

```
python replay_live_check.py ../results/matrix_sf0.1.jsonl
```

The deployable online baselines of Table 7 (lower part) and the PostgreSQL reference check of the TPC-H instances:

```
python replay_baselines.py ../results/matrix_sf0.1.jsonl ../results/matrix_sf1.jsonl ../results/replay_baselines.json
python check_pg_tpch.py "host=localhost user=postgres dbname=postgres" ../results/matrix_sf0.1.jsonl ../results/matrix_sf1.jsonl tpch_pg18_rerun.txt
```

`check_pg_tpch.py` needs `duckdb`, `psycopg` and a PostgreSQL role with TEMP permission. An earlier version of the checker produced the archived `results/tpch_pg18.txt`. The current checker creates session-local temporary tables and reproduced the archived report byte for byte (104 instances, zero value mismatches, and 13 instances with type-only differences). The command above writes a separate report you can compare with the archive.
It loads the reference in temporary tables scoped to its connection. It does not create or drop databases.

Check the expected values of the suite against PostgreSQL (any reachable server):

```
python check_pg_expected.py "host=localhost port=5432 user=postgres dbname=postgres" ../results/divergence_pg18.txt
```

## Notes

- The workloads are derived from TPC-H. The results are not TPC-H benchmark results and are not comparable with published TPC-H results.
- The TPC-H data are not included. `gen_data.py` regenerates them deterministically with DuckDB's TPC-H extension.
- Manuscript preparation. We used ChatGPT, an AI assistant from OpenAI, to help draft and edit text. The authors chose the topic and the argument, supplied the experience described here, and reviewed every claim, source and code listing before submission.
- Claude (Anthropic), through Claude Code, assisted with prototype implementation and experiment scripting. OpenAI Codex assisted with supplemental experiments, analysis and revisions to the reproducibility code. The author specified each component, reviewed the code and checked its behaviour against the engines' own results.

## Licence

MIT. See `LICENSE`.
