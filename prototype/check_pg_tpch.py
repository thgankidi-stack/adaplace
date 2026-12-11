"""Check every TPC-H-derived query instance of the measurement matrix against PostgreSQL.

The prototype engines store TPC-H DECIMAL columns as DOUBLE (Section 5), and the matrix only
checks that all placements of an instance agree with each other. This script provides an
independent reference: it loads TPC-H into PostgreSQL with the specification's types
(DECIMAL(15,2), DATE, ...) from DuckDB's dbgen at the same scale factors, runs the PostgreSQL text
of every instance, normalises the result exactly as the matrix does (adaplace.normalise: numbers
to six significant digits, rows sorted unless the template orders them) and compares it with the
result hash recorded for each placement. A placement whose hash differs is checked once more with
PostgreSQL's integers converted to floating point; if the hashes then agree, the difference is in
the number type only (for example DuckDB's DECIMAL(38,0) counts in Q12) and is reported as
"type only".

Needs duckdb (for dbgen) and psycopg. Usage:
  python check_pg_tpch.py "<dsn>" ../results/matrix_sf0.1.jsonl ../results/matrix_sf1.jsonl [out.txt]
The DSN must allow CREATE DATABASE; databases tpch_sf0_1 and tpch_sf1 are (re)created.
"""
import datetime as dt
import decimal
import hashlib
import json
import os
import sys
import tempfile

import duckdb
import psycopg

ORDERED = {"Q1", "Q3", "Q5", "Q10", "Q12"}  # as in workload.py
TABLES = ["region", "nation", "supplier", "customer", "part", "partsupp", "orders", "lineitem"]


def normalise(rows, ordered):
    """Same rules as adaplace.normalise, applied to Python rows."""
    out = []
    for r in rows:
        o = []
        for v in r:
            if isinstance(v, (float, decimal.Decimal)):
                v = float(v)
            if isinstance(v, float):
                o.append(float(f"{v:.6g}"))
            elif v is None or isinstance(v, (int, str)) and not isinstance(v, bool):
                o.append(v)
            else:
                o.append(str(v))
        out.append(tuple(o))
    return out if ordered else sorted(out, key=repr)


def load(dsn, sf):
    db = f"tpch_sf{str(sf).replace('.', '_')}"
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {db}")
        c.execute(f"CREATE DATABASE {db}")
    con = duckdb.connect()
    con.execute(f"CALL dbgen(sf={sf})")
    target = psycopg.conninfo.make_conninfo(dsn, dbname=db)
    with psycopg.connect(target) as pg, tempfile.TemporaryDirectory() as tmp:
        for t in TABLES:
            cols = con.execute(f"DESCRIBE {t}").fetchall()
            pgtype = {"INTEGER": "integer", "BIGINT": "bigint", "DATE": "date", "VARCHAR": "text"}
            ddl = ", ".join(f"{n} {pgtype.get(ty, ty.lower())}" for n, ty, *_ in cols)
            pg.execute(f"CREATE TABLE {t} ({ddl})")
            path = os.path.join(tmp, f"{t}.csv")
            con.execute(f"COPY {t} TO '{path}' (HEADER false, DELIMITER '|')")
            with pg.cursor().copy(f"COPY {t} FROM STDIN WITH (FORMAT csv, DELIMITER '|')") as cp:
                with open(path, "rb") as f:
                    while chunk := f.read(1 << 20):
                        cp.write(chunk)
        pg.execute("ANALYZE")
        types = {t: [r[1] for r in con.execute(f"DESCRIBE {t}").fetchall()] for t in ("lineitem",)}
    return target, types


def main():
    dsn, paths = sys.argv[1], [p for p in sys.argv[2:] if p.endswith(".jsonl")]
    out = next((p for p in sys.argv[2:] if p.endswith(".txt")), None)
    lines = []
    total = mism = typeonly = 0
    for p in paths:
        inst, sf = {}, None
        for line in open(p):
            r = json.loads(line)
            if r["kind"] == "meta":
                sf = r["sf"]
            elif r["kind"] == "run" and r["status"] == "ok":
                inst.setdefault((r["template"], r["inst"]), {"sql": r["sql"], "hashes": {}})["hashes"][r["arm"]] = r["result_hash"]
        target, types = load(dsn, sf)
        lines.append(f"sf {sf}: lineitem column types in PostgreSQL {types['lineitem']}")
        with psycopg.connect(target) as pg:
            ver = pg.execute("SHOW server_version").fetchone()[0]
            for (tname, k), d in sorted(inst.items()):
                rows = pg.execute(d["sql"]).fetchall()
                norm = normalise(rows, tname in ORDERED)
                h = hashlib.sha1(repr(norm).encode()).hexdigest()
                as_float = [tuple(float(v) if isinstance(v, int) and not isinstance(v, bool) else v for v in r) for r in rows]
                hf = hashlib.sha1(repr(normalise(as_float, tname in ORDERED)).encode()).hexdigest()
                agree = sorted(a for a, x in d["hashes"].items() if x == h)
                tonly = sorted(a for a, x in d["hashes"].items() if x != h and x == hf)
                differ = sorted(a for a, x in d["hashes"].items() if x not in (h, hf))
                total += 1
                status = "MISMATCH" if differ else "match (type only for some placements)" if tonly else "match"
                mism += bool(differ)
                typeonly += bool(tonly and not differ)
                lines.append(f"sf {sf} {tname} inst {k}: {status}; rows {len(rows)}; "
                             f"placements agreeing {len(agree)}/{len(d['hashes'])}"
                             + (f"; type only {tonly}" if tonly else "") + (f"; differ {differ}" if differ else ""))
    lines.insert(0, f"server_version {ver}")
    lines.append(f"instances {total}, value mismatches {mism}, instances with type-only differences {typeonly}")
    text = "\n".join(lines)
    print(text)
    if out:
        open(out, "w").write(text + "\n")


if __name__ == "__main__":
    main()
