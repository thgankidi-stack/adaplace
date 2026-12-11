"""Generate TPC-H data with DuckDB's official dbgen and split it across storage tiers.

Lake tier (Parquet, stands in for Iceberg/object storage): lineitem, orders, partsupp
Operational tier (SQLite row store, stands in for PostgreSQL heap): customer, supplier, part, nation, region
"""
import json
import os
import sqlite3
import sys
import time

import duckdb

LAKE = ["lineitem", "orders", "partsupp"]
OPER = ["customer", "supplier", "part", "nation", "region"]

# SQLite cannot store DATE/DECIMAL natively; we store dates as ISO text and decimals as REAL,
# which is the representation SQLite's own date functions expect.


def main(sf: float, root: str) -> None:
    out = os.path.join(root, f"sf{sf:g}")
    os.makedirs(os.path.join(out, "lake"), exist_ok=True)
    t0 = time.time()
    con = duckdb.connect()
    con.execute("LOAD tpch")
    con.execute(f"CALL dbgen(sf={sf})")
    for t in LAKE:
        # Cast DECIMAL to DOUBLE so every engine sees the same physical type.
        cols = con.execute(f"DESCRIBE {t}").fetchall()
        sel = ", ".join(
            f"CAST({c[0]} AS DOUBLE) AS {c[0]}" if c[1].startswith("DECIMAL") else c[0] for c in cols
        )
        con.execute(
            f"COPY (SELECT {sel} FROM {t}) TO '{out}/lake/{t}.parquet' (FORMAT parquet, ROW_GROUP_SIZE 122880)"
        )
    dbp = os.path.join(out, "operational.sqlite")
    if os.path.exists(dbp):
        os.remove(dbp)
    sq = sqlite3.connect(dbp)
    for t in OPER:
        cols = con.execute(f"DESCRIBE {t}").fetchall()
        ddl = ", ".join(
            f"{c[0]} {'INTEGER' if c[1] in ('INTEGER', 'BIGINT') else 'REAL' if c[1].startswith(('DECIMAL', 'DOUBLE')) else 'TEXT'}"
            for c in cols
        )
        sq.execute(f"CREATE TABLE {t} ({ddl})")
        sel = ", ".join(
            f"CAST({c[0]} AS DOUBLE)" if c[1].startswith("DECIMAL") else f"CAST({c[0]} AS VARCHAR)" if c[1] == "DATE" else c[0]
            for c in cols
        )
        rows = con.execute(f"SELECT {sel} FROM {t}").fetchall()
        sq.executemany(f"INSERT INTO {t} VALUES ({','.join('?' * len(cols))})", rows)
        sq.execute(f"CREATE INDEX {t}_pk ON {t} ({cols[0][0]})")
    sq.commit()
    sq.execute("ANALYZE")
    sq.close()
    counts = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in LAKE + OPER}
    with open(os.path.join(out, "manifest.json"), "w") as f:
        json.dump({"sf": sf, "row_counts": counts, "lake": LAKE, "operational": OPER,
                   "seconds": round(time.time() - t0, 1)}, f, indent=2)
    print(sf, counts, round(time.time() - t0, 1), "s")


if __name__ == "__main__":
    for sf in map(float, sys.argv[1:] or ["0.1"]):
        main(sf, os.path.join(os.path.dirname(__file__), "..", "data"))
