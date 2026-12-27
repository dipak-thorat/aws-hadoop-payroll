"""Incremental SQLite close for a single ingestion worker and immutable files."""
import json
from pipeline import ingest, setup


def reconcile(detail, summary):
    totals = {}
    for period, dept, days, gross, deductions in detail:
        row = totals.setdefault((period, dept), [0] * 5)
        for i, value in enumerate((1, days, gross, deductions, gross - deductions)):
            row[i] += value
    actual = {(r[0], r[1]): list(r[3:]) for r in summary}
    if not totals or len(summary) != len(actual) or totals != actual:
        raise ValueError("department mismatch")
    return sum(row[-1] for row in totals.values())


def close(db, path, approved, fail=False):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS released(id INTEGER PRIMARY KEY, checkpoint TEXT, report TEXT);
    CREATE VIEW IF NOT EXISTS masked_pay AS
    SELECT 'REDACTED' AS employee_id,period,department_id,
           basic+hra+allowance-pf-tax AS net_cents FROM silver;
    """)
    # Staged loads are replayable. Readers only see the released snapshot.
    ingest(db, path)
    with db:
        db.execute("BEGIN IMMEDIATE")
        detail = db.execute("SELECT period,department_id,days_paid,basic+hra+allowance,pf+tax FROM silver")
        summary = db.execute("SELECT * FROM gold ORDER BY period,department_id").fetchall()
        total = reconcile(detail, summary)
        if {(r[0], r[1]): r[-1] for r in summary} != approved:
            raise ValueError("unapproved net")
        stamp = db.execute("SELECT MAX(modified) FROM silver").fetchone()[0]
        db.execute("INSERT OR REPLACE INTO released VALUES(1,?,?)", (stamp, json.dumps(summary)))
        if fail:
            raise RuntimeError("close interrupted")
        return stamp, total


def window(db, upper):
    from datetime import datetime, timedelta
    row = db.execute("SELECT checkpoint FROM released WHERE id=1").fetchone()
    start = row[0] if row else "1900-01-01T00:00:00Z"
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    if datetime.strptime(upper, fmt) < datetime.strptime(start, fmt):
        raise ValueError("regressed bound")
    return (datetime.strptime(start, fmt) - timedelta(hours=48)).strftime(fmt), upper


if __name__ == "__main__":
    import argparse
    from pathlib import Path
    import sqlite3

    parser = argparse.ArgumentParser()
    parser.add_argument("database")
    parser.add_argument("batch", type=Path)
    parser.add_argument("controls", type=Path, help="JSON array of [period, department_id, approved_net_cents]")
    args = parser.parse_args()
    controls = json.loads(args.controls.read_text())
    approved = {(period, dept): net for period, dept, net in controls}
    if len(approved) != len(controls):
        parser.error("duplicate controls")
    connection = sqlite3.connect(args.database)
    setup(connection)
    print(close(connection, args.batch, approved))
    connection.close()
