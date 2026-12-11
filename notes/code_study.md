# Code study notes (commits in repo_commits.txt, all cloned 2026-12-09)

## pg_lake (Snowflake-Labs/pg_lake @ f2ea305)
- Two-process architecture: PostgreSQL + pg_lake extensions; `pgduck_server` runs DuckDB behind the PG wire protocol (README "Architecture"). Separation avoids threading/memory-safety issues of embedding DuckDB in PG's process model.
- Planner hook `LakeTablePlanner` (pg_lake_table/src/planner/query_pushdown.c:283): runs standard_planner FIRST, then if `FullQueryIsPushdownable` (SELECT, no modifying CTE, no FOR UPDATE, no non-shippable expression; :527) it REPLACES the plan with a single `Custom Scan (Query Pushdown)` (GeneratePushdownPlan :1438).
  -> Decision is binary and rule-based (shippability), not cost-based: the local plan's cost is never compared with the pushdown plan.
- Partial pushdown: otherwise each lake table becomes a Foreign Scan (FDW derived from postgres_fdw) pushing projections + shippable filters; PostgreSQL executes the rest (docs/performance.md).
- Heap x Iceberg join: always partial — DuckDB scans Iceberg, PG joins (docs/performance.md "Joins between heap and Iceberg tables").
- FDW costing: constants DEFAULT_FDW_STARTUP_COST 100.0, DEFAULT_FDW_TUPLE_COST 0.01, sort multiplier 1.2 (pg_lake_table.c:114-121), inherited from postgres_fdw; `use_remote_estimate` defaults false (:668) and is forced true only on specific paths (:4641, :4667).
- Shippability taxonomy (engineering-notes/pgduck_shippability.md): non-shippable / conditionally shippable / seamlessly shippable; semantic divergences (integer division 4/10, date_trunc millennium, negative array subscripts, map subscripts). SQL shims in `__lake__internal__nsp__` + RewriteFuncExpr (rewrite_query.c).
- EXPLAIN exposes "Not Vectorized Constructs" — i.e., the reason a query falls back.

## PostgreSQL (@4bb9d21, sparse: optimizer, foreign, postgres_fdw)
- Classic System-R style bottom-up DP (GEQO above threshold); FDW API (GetForeignRelSize/Paths, GetForeignUpperPaths, GetForeignJoinPaths) lets wrappers offer remote paths that compete on cost — but only if the wrapper estimates cost credibly. No mid-query re-optimization.

## DuckDB (@b9101fd1)
- Join order: DPhyp enumerator + greedy fallback (src/optimizer/join_order/dphyp_enumerator.cpp, greedy_join_enumerator.cpp); cost model = sum of intermediate cardinalities (cost_model.cpp ComputeCost: left.cost + right.cost + output_rows).
- Runtime adaptivity is filter-level, not plan-level: join_filter_pushdown_optimizer.cpp, cte_runtime_filter_pushdown.cpp, build_probe_side_optimizer.cpp.

## Apache DataFusion (@8ed9a2e)
- Extensible logical (OptimizerRule trait, optimizer.rs) + physical optimizer rules (physical-optimizer/src: join_selection.rs, filter_pushdown.rs incl. dynamic filters, projection_pushdown.rs, limit_pushdown.rs, topk_*). Rules are user-pluggable -> natural host for a placement rule.

## Trino (@9a7c0e3, sparse)
- Connector SPI pushdown hooks in ConnectorMetadata: applyFilter, applyProjection, applyAggregation, applyJoin, applyLimit, applyTopN, applySample, applyTableFunction — each connector accepts or declines; the engine does not compare cost of pushing vs not pushing for most hooks.
- CBO: io.trino.cost (StatsCalculator rules, CostCalculatorUsingExchanges, CostComparator); ReorderJoins, DetermineJoinDistributionType.
- Adaptive: AdaptiveReorderPartitionedJoin — flips join sides from runtime data-size stats, "only used during Adaptive Planning in FTE" (fault-tolerant execution). Dynamic filtering (AddDynamicFilterSource).

## sqlglot (@19e14d0)
- 35 dialect modules; optimizer RULES (optimizer.py:40): qualify, pushdown_projections, normalize, unnest_subqueries, pushdown_predicates, optimize_joins, eliminate_subqueries, merge_subqueries, eliminate_joins, eliminate_ctes, quote_identifiers, annotate_types, canonicalize, simplify. Rule-based, no cost model -> usable as the dialect-neutral IR + translator for cross-engine fragments.

## Gap for the paper
Every system makes the "where does this run" decision either (a) by capability/shippability rules (pg_lake full pushdown, Trino SPI apply*), or (b) by a cost model that only sees one engine (DuckDB, DataFusion, PG). None closes the loop with observed runtime of the alternative engine. -> Proposed: capability-gated, cost-and-feedback-driven fragment placement.
