"""AdaPlace: capability-gated, feedback-driven fragment placement across heterogeneous engines.

Engines: SQLite (row store; operational tier), DuckDB (vectorized), DataFusion (Arrow-native).
Lake tables are Parquet files readable natively by DuckDB and DataFusion only.

Pipeline: parse (sqlglot, postgres dialect) -> qualify -> fragment (per-table scan fragments with
single-table predicates + projections; root fragment) -> enumerate placements (arms) -> capability gate
-> cost estimate -> policy choice (static / rule / Thompson sampling) -> execute -> feedback.
"""
from __future__ import annotations

import json
import logging
import math
import os
import random
import sqlite3
import threading
import time
from dataclasses import dataclass, field

import datafusion
import duckdb
import pyarrow as pa
import sqlglot
from sqlglot import exp
from sqlglot.errors import ErrorLevel, UnsupportedError
from sqlglot.optimizer.qualify import qualify

ENGINES = ("sqlite", "duckdb", "datafusion")
DIALECT = {"sqlite": "sqlite", "duckdb": "duckdb", "datafusion": "postgres"}


class Timeout(Exception):
    pass


# --------------------------------------------------------------------------------------------
# Catalog and statistics
# --------------------------------------------------------------------------------------------
@dataclass
class TableInfo:
    name: str
    tier: str  # 'lake' | 'oper'
    rows: int
    columns: dict  # name -> sqlglot type string
    stats: dict  # col -> {'min','max','ndv'}


class Catalog:
    def __init__(self, data_dir: str):
        self.dir = data_dir
        man = json.load(open(os.path.join(data_dir, "manifest.json")))
        self.lake_path = {t: os.path.join(data_dir, "lake", f"{t}.parquet").replace("\\", "/") for t in man["lake"]}
        self.sqlite_path = os.path.join(data_dir, "operational.sqlite")
        self.tables: dict[str, TableInfo] = {}
        con = duckdb.connect()
        sq = sqlite3.connect(self.sqlite_path)
        for t in man["lake"]:
            self.tables[t] = self._collect(con, t, "lake", f"read_parquet('{self.lake_path[t]}')")
        for t in man["operational"]:
            cur = sq.execute(f"SELECT * FROM {t}")
            names = [d[0] for d in cur.description]
            arr = pa.table(list(zip(*cur.fetchall())) or [[] for _ in names], names=names)
            con.register(f"__{t}", arr)
            self.tables[t] = self._collect(con, t, "oper", f"__{t}")
        con.close()
        sq.close()

    @staticmethod
    def _collect(con, name, tier, src) -> TableInfo:
        desc = con.execute(f"DESCRIBE SELECT * FROM {src}").fetchall()
        cols = {d[0]: d[1] for d in desc}
        rows = con.execute(f"SELECT count(*) FROM {src}").fetchall()[0][0]
        stats = {}
        for c, typ in cols.items():
            if typ in ("BIGINT", "INTEGER", "DOUBLE", "DATE"):
                mn, mx, ndv = con.execute(f"SELECT min({c}), max({c}), approx_count_distinct({c}) FROM {src}").fetchall()[0]
                stats[c] = {"min": mn, "max": mx, "ndv": max(ndv, 1)}
            else:
                ndv = con.execute(f"SELECT approx_count_distinct({c}) FROM {src}").fetchall()[0][0]
                stats[c] = {"ndv": max(ndv, 1)}
        return TableInfo(name, tier, rows, cols, stats)

    def sqlglot_schema(self):
        m = {"BIGINT": "BIGINT", "INTEGER": "INT", "DOUBLE": "DOUBLE", "DATE": "DATE", "VARCHAR": "VARCHAR"}
        return {t: {c: m.get(ty, "VARCHAR") for c, ty in ti.columns.items()} for t, ti in self.tables.items()}

    def native(self, engine: str, table: str) -> bool:
        tier = self.tables[table].tier
        return (tier == "lake" and engine in ("duckdb", "datafusion")) or (tier == "oper" and engine == "sqlite")


# --------------------------------------------------------------------------------------------
# Fragmentation
# --------------------------------------------------------------------------------------------
@dataclass
class Fragment:
    alias: str
    table: str
    columns: list
    preds: list  # sqlglot expressions (single-table conjuncts)


@dataclass
class Decomposed:
    ast: exp.Select  # qualified query
    frags: dict  # alias -> Fragment
    join_keys: list  # (alias_a, col_a, alias_b, col_b) equi-join conjuncts


def conjuncts(e):
    if e is None:
        return []
    if isinstance(e, exp.And):
        return conjuncts(e.left) + conjuncts(e.right)
    if isinstance(e, exp.Paren):
        return conjuncts(e.this) if isinstance(e.this, exp.And) else [e]
    return [e]


def decompose(sql: str, cat: Catalog) -> Decomposed:
    ast = qualify(sqlglot.parse_one(sql, read="postgres"), schema=cat.sqlglot_schema(), dialect="postgres",
                  quote_identifiers=False)
    assert isinstance(ast, exp.Select)
    if any(isinstance(s, exp.Subquery) for s in ast.find_all(exp.Subquery)):
        raise ValueError("subqueries not supported by prototype fragmenter")
    frags = {}
    for t in ast.find_all(exp.Table):
        alias = t.alias_or_name
        frags[alias] = Fragment(alias, t.name, [], [])
    for c in ast.find_all(exp.Column):
        f = frags.get(c.table)
        if f is not None and c.name not in f.columns:
            f.columns.append(c.name)
    joins = []
    where = ast.args.get("where")
    for cj in conjuncts(where.this if where else None):
        tabs = {c.table for c in cj.find_all(exp.Column)}
        if len(tabs) == 1:
            frags[tabs.pop()].preds.append(cj)
        elif isinstance(cj, exp.EQ) and isinstance(cj.left, exp.Column) and isinstance(cj.right, exp.Column):
            joins.append((cj.left.table, cj.left.name, cj.right.table, cj.right.name))
    return Decomposed(ast, frags, joins)


# --------------------------------------------------------------------------------------------
# Placement arms
# --------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class Arm:
    root: str  # engine running the root fragment
    lake_engine: str | None = None  # engine computing non-native lake fragments (when root == sqlite)
    sip: bool = False  # sideways key passing from operational fragments into lake fragments
    pushdown: bool = True  # filter pushdown into fragments (False only for naive baseline B1)

    @property
    def name(self):
        s = self.root if self.lake_engine is None else f"{self.root}<-{self.lake_engine}"
        return s + ("+sip" if self.sip else "") + ("" if self.pushdown else "[nopush]")


def enumerate_arms(d: Decomposed, cat: Catalog) -> list[Arm]:
    tiers = {cat.tables[f.table].tier for f in d.frags.values()}
    arms = [Arm("duckdb"), Arm("datafusion"), Arm("sqlite", "duckdb"), Arm("sqlite", "datafusion")]
    if tiers == {"lake", "oper"} and _sip_pairs(d, cat):
        arms.append(Arm("sqlite", "duckdb", sip=True))
        arms.append(Arm("sqlite", "datafusion", sip=True))
    return arms


def _sip_pairs(d: Decomposed, cat: Catalog):
    """Equi-join pairs (lake_alias, lake_col, oper_alias, oper_col) where the operational side is filtered."""
    out = []
    for a, ca, b, cb in d.join_keys:
        ta, tb = cat.tables[d.frags[a].table].tier, cat.tables[d.frags[b].table].tier
        if ta == "oper" and tb == "lake":
            a, ca, b, cb, ta, tb = b, cb, a, ca, tb, ta
        if ta == "lake" and tb == "oper" and d.frags[b].preds:
            out.append((a, ca, b, cb))
    return out


# --------------------------------------------------------------------------------------------
# Capability gate
# --------------------------------------------------------------------------------------------
# Function deny-lists. DuckDB entries come from pg_lake's shippability notes (non-shippable to DuckDB);
# SQLite entries are functions absent from SQLite's core library.
DENY = {
    "duckdb": {"WIDTH_BUCKET"},
    "datafusion": {"WIDTH_BUCKET"},
    "sqlite": {"WIDTH_BUCKET", "REGEXP_REPLACE", "REGEXP_LIKE", "DATE_TRUNC"},
}
# Engines whose '/' on two integers yields a fractional result (PostgreSQL truncates).
FLOAT_DIV = {"duckdb"}
# Engines that type decimal literals as binary floating point (PostgreSQL: exact numeric).
FLOAT_LITERALS = {"datafusion", "sqlite"}
# Engines whose date_trunc('century'|'millennium') boundaries differ from PostgreSQL (pg_lake notes).
TRUNC_DIVERGE = {"duckdb"}


@dataclass
class GateResult:
    ok: bool
    sql: str | None
    repairs: list = field(default_factory=list)
    reasons: list = field(default_factory=list)


def gate(ast: exp.Expression, engine: str, schema: dict | None = None, enabled: bool = True) -> GateResult:
    """Translate a postgres-semantics AST to `engine`, repairing or rejecting known divergences."""
    node = ast.copy()
    repairs, reasons = [], []
    if enabled:
        from sqlglot.optimizer.annotate_types import annotate_types
        try:
            node = annotate_types(node, schema=schema or {}, dialect="postgres")
        except Exception:
            pass
        for f in node.find_all(exp.Func):
            nm = (f.sql_name() if not isinstance(f, exp.Anonymous) else f.name).upper()
            if nm in DENY.get(engine, ()):
                reasons.append(f"function {nm} not available on {engine}")
        if engine in FLOAT_LITERALS:
            from decimal import Decimal
            for op in list(node.find_all(exp.Add, exp.Sub, exp.Mul)):
                l, r = op.left, op.right
                if isinstance(l, exp.Literal) and isinstance(r, exp.Literal) and not l.is_string and not r.is_string                         and ("." in l.this or "." in r.this):
                    a, b = Decimal(l.this), Decimal(r.this)
                    v = a + b if isinstance(op, exp.Add) else a - b if isinstance(op, exp.Sub) else a * b
                    op.replace(exp.Literal.number(str(v)))
                    repairs.append("decimal literal arithmetic folded exactly")
        if engine in FLOAT_DIV:
            for dv in list(node.find_all(exp.Div)):
                lt, rt = dv.left.type, dv.right.type
                if lt and rt and lt.is_type(*exp.DataType.INTEGER_TYPES) and rt.is_type(*exp.DataType.INTEGER_TYPES):
                    dv.replace(exp.Cast(this=exp.Anonymous(this="TRUNC", expressions=[
                        exp.Div(this=exp.Cast(this=dv.left.copy(), to=exp.DataType.build("DOUBLE")),
                                expression=dv.right.copy())]), to=exp.DataType.build("BIGINT")))
                    repairs.append("integer division -> truncating division")
        if engine in TRUNC_DIVERGE:
            for tr in node.find_all(exp.DateTrunc, exp.TimestampTrunc):
                unit = tr.args.get("unit")
                u = (unit.name if unit is not None else "").lower()
                if u in ("century", "millennium", "centuries", "millennia"):
                    reasons.append(f"date_trunc('{u}') boundary differs on {engine}")
        for sub in node.find_all(exp.Bracket):
            idx = sub.expressions[0] if sub.expressions else None
            neg = isinstance(idx, exp.Neg) or (isinstance(idx, exp.Literal) and idx.this.startswith("-"))
            if engine != "sqlite" and (neg or not isinstance(idx, (exp.Literal,))):
                reasons.append("array subscript may be negative (semantics differ)")
        if reasons:
            return GateResult(False, None, repairs, reasons)
    try:
        sql = node.sql(dialect=DIALECT[engine], unsupported_level=ErrorLevel.RAISE if enabled else ErrorLevel.IGNORE)
    except UnsupportedError as e:
        return GateResult(False, None, repairs, [f"unsupported by sqlglot: {str(e)[:80]}"])
    return GateResult(True, sql, repairs, reasons)


# --------------------------------------------------------------------------------------------
# Cost model (static, set a priori — see paper §4.4)
# --------------------------------------------------------------------------------------------
SCAN = {"duckdb": 1.0, "datafusion": 1.0, "sqlite": 20.0}  # per input row scanned natively
MOVE = {"duckdb": 0.5, "datafusion": 0.5, "sqlite": 30.0}  # per row*column moved INTO the engine
ROOT = {"duckdb": 2.0, "datafusion": 2.0, "sqlite": 25.0}  # per row entering the root fragment
SIP_KEY = 1.0  # per key shipped


def _lit(e):
    try:
        v = duckdb.sql(f"SELECT {e.sql(dialect='duckdb')}").fetchall()[0][0]
        return v
    except Exception:
        return None


def _frac(v, mn, mx):
    import datetime as dt
    if v is None or mn is None or mx is None:
        return None
    if isinstance(v, dt.datetime):
        v = v.date()
    if isinstance(mn, dt.date):
        v, mn, mx = (x.toordinal() if isinstance(x, dt.date) else None for x in (v, mn, mx))
        if v is None:
            return None
    try:
        return min(max((float(v) - float(mn)) / max(float(mx) - float(mn), 1e-9), 0.0), 1.0)
    except (TypeError, ValueError):
        return None


def selectivity(p, ti: TableInfo) -> float:
    """System-R style selectivity with min/max/ndv statistics."""
    if isinstance(p, exp.Paren):
        return selectivity(p.this, ti)
    if isinstance(p, exp.Or):
        a, b = selectivity(p.left, ti), selectivity(p.right, ti)
        return min(a + b - a * b, 1.0)
    if isinstance(p, exp.And):
        return selectivity(p.left, ti) * selectivity(p.right, ti)
    if isinstance(p, exp.Not):
        return 1 - selectivity(p.this, ti)
    col = next(p.find_all(exp.Column), None)
    st = ti.stats.get(col.name, {}) if col is not None else {}
    ndv = st.get("ndv", 10)
    if isinstance(p, exp.EQ):
        return 1.0 / ndv if not all(isinstance(x, exp.Column) for x in (p.left, p.right)) else 0.1
    if isinstance(p, exp.In):
        return min(len(p.expressions) / ndv, 1.0)
    if isinstance(p, exp.Between):
        lo, hi = _frac(_lit(p.args["low"]), st.get("min"), st.get("max")), _frac(_lit(p.args["high"]), st.get("min"), st.get("max"))
        return max(hi - lo, 1.0 / ndv) if lo is not None and hi is not None else 0.25
    if isinstance(p, (exp.LT, exp.LTE, exp.GT, exp.GTE)):
        left_col = isinstance(p.left, exp.Column)
        other = p.right if left_col else p.left
        f = _frac(_lit(other), st.get("min"), st.get("max"))
        if f is None:
            return 1 / 3
        less = isinstance(p, (exp.LT, exp.LTE)) == left_col
        return max(f if less else 1 - f, 1.0 / ndv)
    if isinstance(p, exp.Like):
        return 0.1
    return 1 / 3


def frag_rows(f: Fragment, cat: Catalog, pushdown=True) -> float:
    ti = cat.tables[f.table]
    s = 1.0
    if pushdown:
        for p in f.preds:
            s *= selectivity(p, ti)
    return max(ti.rows * s, 1.0)


def estimate_cost(d: Decomposed, arm: Arm, cat: Catalog) -> float:
    c = 0.0
    root_in = 0.0
    sip = {la: (oa, oc) for la, lc, oa, oc in _sip_pairs(d, cat)} if arm.sip else {}
    for a, f in d.frags.items():
        ti = cat.tables[f.table]
        rows = frag_rows(f, cat, arm.pushdown)
        if cat.native(arm.root, f.table):
            c += SCAN[arm.root] * ti.rows
            root_in += rows
            continue
        src = "sqlite" if ti.tier == "oper" else arm.lake_engine
        c += SCAN[src] * ti.rows
        if a in sip:
            oa, oc = sip[a]
            keys = frag_rows(d.frags[oa], cat)
            ndv = cat.tables[d.frags[oa].table].stats.get(oc, {}).get("ndv", keys)
            rows *= min(keys / max(ndv, 1), 1.0)
            c += SIP_KEY * keys
        c += MOVE[arm.root] * rows * len(f.columns)
        root_in += rows
    c += ROOT[arm.root] * root_in
    return c


# --------------------------------------------------------------------------------------------
# Execution
# --------------------------------------------------------------------------------------------
def _arrow_to_rows(t: pa.Table):
    cols = []
    for col in t.columns:
        if pa.types.is_date(col.type) or pa.types.is_timestamp(col.type):
            cols.append([None if v is None else str(v) for v in col.to_pylist()])
        else:
            cols.append(col.to_pylist())
    return list(zip(*cols)) if cols else []


class Executor:
    def __init__(self, cat: Catalog, timeout_s: float = 120.0, threads: int = 8):
        self.cat = cat
        self.timeout = timeout_s
        self.threads = threads
        self.sessions = {}  # persistent engine sessions (like pgduck_server's long-lived process)
        self._created = []  # (engine, name) objects to drop after each execution

    def _deadline_check(self, deadline):
        if time.perf_counter() > deadline:
            raise Timeout()

    # -- engine sessions -------------------------------------------------------------------
    def _duck(self):
        con = duckdb.connect(config={"threads": self.threads})
        for t, p in self.cat.lake_path.items():
            con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{p}')")
        return con

    def _df(self):
        cfg = datafusion.SessionConfig().with_target_partitions(self.threads)
        ctx = datafusion.SessionContext(cfg)
        for t, p in self.cat.lake_path.items():
            ctx.register_parquet(t, p)
        return ctx

    def _sqlite(self):
        con = sqlite3.connect(f"file:{self.cat.sqlite_path}?mode=ro", uri=True, check_same_thread=False)
        con.execute("PRAGMA temp_store=MEMORY")
        return con

    @staticmethod
    def _run(engine, sess, sql, deadline) -> pa.Table:
        if engine == "duckdb":
            timer = threading.Timer(max(deadline - time.perf_counter(), 0.01), sess.interrupt)
            timer.start()
            try:
                return sess.sql(sql).to_arrow_table()
            except duckdb.InterruptException:
                raise Timeout()
            finally:
                timer.cancel()
        if engine == "datafusion":
            return sess.sql(sql).to_arrow_table()
        sess.set_progress_handler(lambda: 1 if time.perf_counter() > deadline else 0, 10000)
        try:
            cur = sess.execute(sql)
            names = [x[0] for x in cur.description]
            rows = cur.fetchall()
        except sqlite3.OperationalError as e:
            if "interrupted" in str(e):
                raise Timeout()
            raise
        finally:
            sess.set_progress_handler(None, 0)
        return pa.table(list(map(list, zip(*rows))) if rows else [[] for _ in names], names=names)

    def _load(self, engine, sess, name, tbl: pa.Table, deadline):
        self._created.append((engine, name))
        if engine == "duckdb":
            sess.register(name, tbl)
        elif engine == "datafusion":
            sess.register_record_batches(name, [tbl.to_batches() or [pa.record_batch([pa.array([], type=c.type) for c in tbl.columns], names=tbl.column_names)]])
        else:
            types = []
            for c in tbl.schema:
                types.append("INTEGER" if pa.types.is_integer(c.type) else "REAL" if pa.types.is_floating(c.type) else "TEXT")
            sess.execute(f"CREATE TEMP TABLE {name} ({', '.join(f'{n} {t}' for n, t in zip(tbl.column_names, types))})")
            rows = _arrow_to_rows(tbl)
            ph = ",".join("?" * len(tbl.column_names))
            for i in range(0, len(rows), 50000):
                self._deadline_check(deadline)
                sess.executemany(f"INSERT INTO {name} VALUES ({ph})", rows[i:i + 50000])

    def execute(self, d: Decomposed, arm: Arm, schema, gate_on=True):
        """Execute `d` under placement `arm`. Returns (arrow result, timings dict)."""
        t0 = time.perf_counter()
        deadline = t0 + self.timeout
        sessions = self.sessions

        def sess(e):
            if e not in sessions:
                sessions[e] = {"duckdb": self._duck, "datafusion": self._df, "sqlite": self._sqlite}[e]()
            return sessions[e]

        try:
            return self._execute(d, arm, schema, gate_on, sess, t0, deadline)
        finally:
            for e, name in self._created:
                try:
                    if e == "duckdb":
                        sessions[e].unregister(name)
                    elif e == "datafusion":
                        sessions[e].deregister_table(name)
                    else:
                        sessions[e].execute(f"DROP TABLE IF EXISTS temp.{name}")
                except Exception:
                    pass
            self._created = []

    def _execute(self, d, arm, schema, gate_on, sess, t0, deadline):
        timing = {"fragments": 0.0, "move": 0.0, "root": 0.0, "moved_rows": 0, "moved_bytes": 0}
        root_ast = d.ast.copy()
        where = root_ast.args.get("where")
        remaining = conjuncts(where.this if where else None)
        sip = {la: (lc, oa, oc) for la, lc, oa, oc in _sip_pairs(d, self.cat)} if arm.sip else {}
        frag_results = {}
        schema = dict(schema)  # R6: moved fragment results keep their source column types
        for f in d.frags.values():
            schema[f"__f_{f.alias}"] = {c: schema[f.table][c] for c in f.columns}
        # operational fragments first (SIP needs their keys)
        order = sorted(d.frags.values(), key=lambda f: self.cat.tables[f.table].tier != "oper")
        for f in order:
            if self.cat.native(arm.root, f.table):
                continue
            ti = self.cat.tables[f.table]
            src = "sqlite" if ti.tier == "oper" else arm.lake_engine
            preds = f.preds if arm.pushdown else []
            q = exp.select(*[exp.column(c, table=f.alias) for c in f.columns]).from_(
                exp.Table(this=exp.to_identifier(f.table), alias=exp.TableAlias(this=exp.to_identifier(f.alias))))
            for p in preds:
                q = q.where(p.copy())
            if f.alias in sip:
                lc, oa, oc = sip[f.alias]
                if oa in frag_results:
                    keys = frag_results[oa].column(oc).unique()
                else:  # operational side is native to the root (SQLite): fetch its distinct keys there
                    of = d.frags[oa]
                    kq = exp.select(exp.column(oc, table=oa)).distinct().from_(
                        exp.Table(this=exp.to_identifier(of.table), alias=exp.TableAlias(this=exp.to_identifier(oa))))
                    for p in of.preds:
                        kq = kq.where(p.copy())
                    t1 = time.perf_counter()
                    keys = self._run("sqlite", sess("sqlite"), gate(kq, "sqlite", schema).sql, deadline).column(0)
                    timing["fragments"] += time.perf_counter() - t1
                    timing["sip_keys"] = len(keys)
                kt = pa.table({"k": keys})
                self._load(src, sess(src), f"__keys_{f.alias}", kt, deadline)
                q = q.where(exp.condition(f"{f.alias}.{lc} IN (SELECT k FROM __keys_{f.alias})"))
            g = gate(q, src, schema, enabled=gate_on)
            if not g.ok:
                raise RuntimeError(f"gate rejected fragment on {src}: {g.reasons}")
            t1 = time.perf_counter()
            frag_results[f.alias] = self._run(src, sess(src), g.sql, deadline)
            timing["fragments"] += time.perf_counter() - t1
            self._deadline_check(deadline)
            t1 = time.perf_counter()
            self._load(arm.root, sess(arm.root), f"__f_{f.alias}", frag_results[f.alias], deadline)
            timing["move"] += time.perf_counter() - t1
            timing["moved_rows"] += frag_results[f.alias].num_rows
            timing["moved_bytes"] += frag_results[f.alias].nbytes
            # rewrite root: table -> fragment result; drop pushed predicates
            for t in root_ast.find_all(exp.Table):
                if t.alias_or_name == f.alias:
                    t.set("this", exp.to_identifier(f"__f_{f.alias}"))
            pushed = {p.sql() for p in preds}
            remaining = [c for c in remaining if c.sql() not in pushed]
        root_ast.set("where", exp.Where(this=exp.and_(*remaining)) if remaining else None)
        g = gate(root_ast, arm.root, schema, enabled=gate_on)
        if not g.ok:
            raise RuntimeError(f"gate rejected root on {arm.root}: {g.reasons}")
        t1 = time.perf_counter()
        res = self._run(arm.root, sess(arm.root), g.sql, deadline)
        timing["root"] = time.perf_counter() - t1
        timing["total"] = time.perf_counter() - t0
        return res, timing


def arm_feasible(d: Decomposed, arm: Arm, cat: Catalog, schema) -> GateResult:
    """Static gate check of an arm before execution (root and fragment translations)."""
    reasons = []
    for f in d.frags.values():
        if cat.native(arm.root, f.table):
            continue
        src = "sqlite" if cat.tables[f.table].tier == "oper" else arm.lake_engine
        q = exp.select("*").from_(f.table)
        for p in f.preds:
            q = q.where(p.copy())
        g = gate(q, src, schema)
        reasons += g.reasons
    g = gate(d.ast, arm.root, schema)
    reasons += g.reasons
    return GateResult(not reasons, None, [], reasons)


# --------------------------------------------------------------------------------------------
# Policies
# --------------------------------------------------------------------------------------------
class StaticCost:
    name = "B3-static-cost"

    def choose(self, ctx, arms, costs):
        return min(arms, key=lambda a: costs[a])

    def update(self, *a):
        pass


class PgLakeRule:
    """pg_lake behaviour: full pushdown to DuckDB iff all tables are lake tables and everything is
    shippable; otherwise lake scans are pushed to DuckDB and PostgreSQL (here SQLite) runs the rest."""
    name = "B2-pg_lake-rule"

    def __init__(self, cat):
        self.cat = cat

    def choose(self, ctx, arms, costs, d=None):
        all_lake = all(self.cat.tables[f.table].tier == "lake" for f in d.frags.values())
        full = Arm("duckdb")
        return full if all_lake and full in arms else Arm("sqlite", "duckdb")

    def update(self, *a):
        pass


class ThompsonPlacement:
    """AdaPlace policy: log-runtime model  log t = log c_hat + beta + delta_arm + u_{ctx,arm} + eps,
    with Gaussian posteriors; Thompson sampling over gate-approved arms."""
    name = "AdaPlace"

    def __init__(self, tau_arm=1.0, tau_ctx=0.5, sigma=0.25, seed=0):
        self.tau_arm2, self.tau_ctx2, self.s2 = tau_arm ** 2, tau_ctx ** 2, sigma ** 2
        self.obs = []  # (ctx, armname, log c, log t)
        self.rng = random.Random(seed)

    def _posteriors(self):
        if not self.obs:
            return 0.0, {}, {}
        beta = sum(lt - lc for _, _, lc, lt in self.obs) / len(self.obs)
        by_arm, by_ca = {}, {}
        for c, a, lc, lt in self.obs:
            by_arm.setdefault(a, []).append(lt - lc - beta)
        arm_post = {}
        for a, rs in by_arm.items():
            # between-context variance (tau_ctx2) acts as per-observation noise for the pooled arm effect
            prec = 1 / self.tau_arm2 + len(rs) / (self.tau_ctx2 + self.s2)
            arm_post[a] = (sum(rs) / (self.tau_ctx2 + self.s2) / prec, 1 / prec)
        for c, a, lc, lt in self.obs:
            by_ca.setdefault((c, a), []).append(lt - lc - beta - arm_post[a][0])
        ca_post = {}
        for k, rs in by_ca.items():
            prec = 1 / self.tau_ctx2 + len(rs) / self.s2
            ca_post[k] = (sum(rs) / self.s2 / prec, 1 / prec)
        return beta, arm_post, ca_post

    def choose(self, ctx, arms, costs, d=None):
        beta, ap, cp = self._posteriors()
        best, bv = None, math.inf
        for a in arms:
            m1, v1 = ap.get(a.name, (0.0, self.tau_arm2))
            m2, v2 = cp.get((ctx, a.name), (0.0, self.tau_ctx2))
            if not self.obs:
                v1 = v2 = 0.0  # cold start: trust the static model
            val = math.log(costs[a]) + beta + self.rng.gauss(m1, math.sqrt(v1)) + self.rng.gauss(m2, math.sqrt(v2))
            if val < bv:
                best, bv = a, val
        return best

    def update(self, ctx, arm, cost, runtime):
        self.obs.append((ctx, arm.name, math.log(cost), math.log(max(runtime, 1e-4))))


# --------------------------------------------------------------------------------------------
# Result normalisation for cross-engine comparison
# --------------------------------------------------------------------------------------------
def normalise(t: pa.Table, ordered: bool):
    rows = []
    for r in zip(*[c.to_pylist() for c in t.columns]):
        out = []
        for v in r:
            if hasattr(v, "as_integer_ratio") and not isinstance(v, (int, bool)):  # float or Decimal
                v = float(v)
            if isinstance(v, float):
                out.append(float(f"{v:.6g}"))
            elif v is None or isinstance(v, (int, str)):
                out.append(v)
            else:
                out.append(str(v))
        rows.append(tuple(out))
    return rows if ordered else sorted(rows, key=repr)
