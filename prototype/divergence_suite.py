"""RQ3: semantic-divergence suite. Each case is a PostgreSQL-semantics query with its PostgreSQL result
(taken from PostgreSQL's documented semantics; sources noted). It is transpiled with sqlglot to each
target engine, either naively (no gate) or through the AdaPlace capability gate, and executed.

Outcome per (case, engine, mode):
  correct        engine returns the PostgreSQL result
  silent_wrong   engine returns a different value without error   <-- the dangerous case
  loud_error     translation or execution raises (detected; query can fall back)
  rejected       the gate refuses the placement (query falls back to the home engine)
"""
import datetime as dt
import json
import sqlite3
import sys
import warnings
from decimal import Decimal

warnings.filterwarnings("ignore")
import datafusion
import duckdb
import sqlglot
from sqlglot.errors import ErrorLevel

import adaplace as A

ERR = "ERROR"
# (id, category, postgres SQL, expected PostgreSQL value, provenance)
CASES = [
    ("D01", "arithmetic", "SELECT 4 / 10", 0, "pg_lake engineering note (float division)"),
    ("D02", "arithmetic", "SELECT -7 / 2", -3, "PG docs: integer division truncates toward zero"),
    ("D03", "arithmetic", "SELECT -7 % 2", -1, "PG docs: modulo takes sign of dividend"),
    ("D04", "arithmetic", "SELECT 10 / 4 * 1.0", 2.0, "PG integer division precedes numeric multiply"),
    ("D05", "arithmetic", "SELECT CASE WHEN 0.06 + 0.01 = 0.07 THEN 1 ELSE 0 END", 1, "PG numeric literals are exact"),
    ("D06", "arithmetic", "SELECT 1 / 0", ERR, "PG raises division_by_zero"),
    ("D07", "arithmetic", "SELECT 2 ^ 3", 8, "PG ^ is exponentiation"),
    ("D08", "arithmetic", "SELECT round(2.5)", 3, "PG round(numeric) rounds half away from zero"),
    ("D09", "arithmetic", "SELECT round(-2.5)", -3, "PG round(numeric) rounds half away from zero"),
    ("D10", "arithmetic", "SELECT trunc(-2.7)", -2, "PG trunc toward zero"),
    ("D11", "cast", "SELECT CAST(3.7 AS INTEGER)", 4, "PG numeric->int cast rounds"),
    ("D12", "cast", "SELECT CAST(-3.5 AS INTEGER)", -4, "PG numeric->int cast rounds half away from zero"),
    ("D13", "temporal", "SELECT date_trunc('century', DATE '2001-05-01')", "2001-01-01", "pg_lake note (century starts 2001)"),
    ("D14", "temporal", "SELECT date_trunc('millennium', DATE '2001-05-01')", "2001-01-01", "pg_lake note (millennium starts 2001)"),
    ("D15", "temporal", "SELECT DATE '2024-01-31' + INTERVAL '1 month'", "2024-02-29", "PG clamps to month end"),
    ("D16", "temporal", "SELECT EXTRACT(dow FROM DATE '2024-01-07')", 0, "PG dow: Sunday = 0"),
    ("D17", "temporal", "SELECT DATE '1995-03-31' < DATE '1995-03-01' + INTERVAL '1' MONTH", True, "PG date + interval yields timestamp 1995-04-01"),
    ("D18", "array", "SELECT (ARRAY[1,2,3])[-1]", None, "pg_lake note (negative subscript is NULL in PG)"),
    ("D19", "array", "SELECT (ARRAY[1,2,3])[1]", 1, "PG arrays are 1-based"),
    ("D20", "string", "SELECT 'abc' LIKE 'ABC'", False, "PG LIKE is case-sensitive"),
    ("D21", "string", "SELECT 'abc' || NULL", None, "PG || with NULL yields NULL"),
    ("D22", "string", "SELECT 'x' || 1", "x1", "PG anynonarray || text"),
    ("D23", "string", "SELECT position('b' IN 'abc')", 2, "PG position is 1-based"),
    ("D24", "string", "SELECT substring('hello', 2, 3)", "ell", "PG substring(text,int,int)"),
    ("D25", "string", "SELECT length('héllo')", 5, "PG length counts characters"),
    ("D26", "null", "SELECT GREATEST(1, NULL)", 1, "PG GREATEST ignores NULLs"),
    ("D27", "null", "SELECT x FROM (VALUES (1), (NULL)) AS t(x) ORDER BY x LIMIT 1", 1, "PG ASC sorts NULLs last"),
    ("D28", "null", "SELECT x FROM (VALUES (1), (NULL)) AS t(x) ORDER BY x DESC LIMIT 1", None, "PG DESC sorts NULLs first"),
    ("D29", "aggregate", "SELECT avg(x) FROM (VALUES (1), (2)) AS t(x)", 1.5, "PG avg(int) is numeric"),
    ("D30", "aggregate", "SELECT sum(x) / count(x) FROM (VALUES (1), (2)) AS t(x)", 1, "PG bigint / bigint truncates"),
]


def norm(v):
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, (int, float, Decimal)):
        return float(v)
    if isinstance(v, (dt.datetime, dt.date)):
        s = v.isoformat().replace("T", " ")
        return s[:10] if s.endswith("00:00:00") or len(s) == 10 else s
    if isinstance(v, str):
        if len(v) >= 10 and v[4] == "-" and v[7] == "-" and v[10:].strip(" 0:") == "":
            return v[:10]
        try:
            return float(v)
        except ValueError:
            return v
    return v


def run(engine, sql):
    if engine == "duckdb":
        return duckdb.connect().sql(sql).fetchall()[0][0]
    if engine == "datafusion":
        t = datafusion.SessionContext().sql(sql).to_arrow_table()
        return t.column(0)[0].as_py()
    return sqlite3.connect(":memory:").execute(sql).fetchone()[0]


def main(out):
    rows = []
    for cid, cat, sql, expected, prov in CASES:
        ast = sqlglot.parse_one(sql, read="postgres")
        for engine in A.ENGINES:
            for mode in ("naive", "gated"):
                rec = {"id": cid, "category": cat, "engine": engine, "mode": mode, "sql_pg": sql,
                       "expected": expected, "provenance": prov}
                if mode == "naive":
                    try:
                        tsql = ast.sql(dialect=A.DIALECT[engine], unsupported_level=ErrorLevel.IGNORE)
                    except Exception as e:
                        rec.update(outcome="loud_error", detail=f"translate: {e}"[:200]); rows.append(rec); continue
                    repairs = []
                else:
                    g = A.gate(ast, engine, {})
                    if not g.ok:
                        rec.update(outcome="rejected", detail="; ".join(g.reasons)[:200]); rows.append(rec); continue
                    tsql, repairs = g.sql, g.repairs
                rec["sql_target"], rec["repairs"] = tsql, repairs
                try:
                    got = run(engine, tsql)
                except Exception as e:
                    rec.update(outcome="correct" if expected == ERR else "loud_error", detail=f"{type(e).__name__}: {e}"[:200])
                    rows.append(rec); continue
                rec["got"] = repr(got)
                if expected == ERR:
                    rec["outcome"] = "silent_wrong"
                else:
                    a, b = norm(got), norm(expected)
                    same = (a == b) or (isinstance(a, float) and isinstance(b, float) and abs(a - b) < 1e-9)
                    rec["outcome"] = "correct" if same else "silent_wrong"
                rows.append(rec)
    with open(out, "w") as f:
        for r in rows:
            f.write(json.dumps(r, default=str) + "\n")
    # summary
    from collections import Counter
    for mode in ("naive", "gated"):
        for engine in A.ENGINES:
            c = Counter(r["outcome"] for r in rows if r["mode"] == mode and r["engine"] == engine)
            print(f"{mode:6} {engine:11} " + " ".join(f"{k}={c.get(k, 0)}" for k in ("correct", "silent_wrong", "loud_error", "rejected")))
    print()
    for r in rows:
        if r["outcome"] == "silent_wrong":
            print(f"  {r['mode']:6} {r['engine']:11} {r['id']} {r['sql_pg'][:60]:60} expected={r['expected']!r} got={r.get('got')}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "../results/divergence.jsonl")
