"""Execute every case of the divergence suite on a PostgreSQL server and compare the result with the
expected value recorded in divergence_suite.CASES (Section 7.4 of the paper).
Usage: python check_pg_expected.py "host=localhost port=5432 user=postgres dbname=postgres" [out.txt]
Requires psycopg 3. A date_trunc on a date returns a timestamp in PostgreSQL; the script reports such
cases as matching when the timestamp is midnight of the expected day.
"""
import datetime as dt
import sys

import psycopg

from divergence_suite import CASES, ERR, norm


def same(got, exp):
    if exp == ERR or got == ERR:
        return got == exp
    if isinstance(got, dt.datetime) and isinstance(exp, str) and len(exp) == 10:
        return got.time() == dt.time(0) and got.date().isoformat() == exp
    return norm(got) == norm(exp)


def main(dsn, out=None):
    con = psycopg.connect(dsn, autocommit=True)
    con.execute("SET TIME ZONE 'UTC'")
    lines = [f"server_version {con.execute('SHOW server_version').fetchone()[0]}"]
    bad = 0
    for cid, _cat, sql, exp, _prov in CASES:
        try:
            got = con.execute(sql).fetchone()[0]
        except psycopg.Error:
            got = ERR
        ok = same(got, exp)
        bad += not ok
        lines.append(f"{cid}\t{'match' if ok else 'MISMATCH'}\texpected={exp!r}\tpostgres={got!r}")
    lines.append(f"mismatches {bad} of {len(CASES)}")
    text = "\n".join(lines) + "\n"
    print(text, end="")
    if out:
        open(out, "w", encoding="utf-8").write(text)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None)
