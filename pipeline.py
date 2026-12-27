"""Incremental reference runner. Each file commits or rolls back as a unit."""
import csv
import hashlib
import io
import json
import sqlite3
import sys
from pathlib import Path

from contract import DIMS, FIELDS, KEYS, NUMBERS, normalize

ROOT = Path(__file__).resolve().parent
VERSION = KEYS + ["modified", "seq"]


def setup(db, folder=ROOT / "data"):
    columns = ",".join(k + (" INTEGER" if k in NUMBERS else " TEXT") for k in FIELDS)
    with db:
        db.execute("CREATE TABLE IF NOT EXISTS versions (" + columns +
                   ", PRIMARY KEY (" + ",".join(VERSION) + "))")
        db.execute("CREATE TABLE IF NOT EXISTS batches (digest TEXT PRIMARY KEY, source TEXT, raw INT, added INT, rejected INT, duplicates INT)")
        db.execute("CREATE TABLE IF NOT EXISTS bronze (digest TEXT, line INT, payload TEXT, reason TEXT)")
        for name, names in DIMS.items():
            db.execute(f"CREATE TABLE IF NOT EXISTS {name} ({names[0]} TEXT PRIMARY KEY, {names[1]} TEXT)")
            db.execute("DELETE FROM " + name)
            with (folder / (name + ".csv")).open(newline="") as source:
                reader = csv.reader(source)
                if next(reader) != names:
                    raise ValueError("dimension schema")
                for values in reader:
                    if len(values) != 2 or not all(v.strip() for v in values):
                        raise ValueError("invalid dimension")
                    db.execute(f"INSERT INTO {name} VALUES (?,?)", values)
        for name in ("silver", "gold"):
            sql = (ROOT / (name + ".sql")).read_text()
            db.execute("DROP VIEW IF EXISTS " + name)
            db.execute(f"CREATE VIEW {name} AS " + sql)
        reconcile(db)


def reconcile(db):
    for name, (key, _) in DIMS.items():
        source = "accounts" if name == "customers" else "silver"
        if db.execute(f"SELECT {key} FROM {source} EXCEPT SELECT {key} FROM {name}").fetchone():
            raise ValueError("unmatched " + key)
    db.execute("SELECT * FROM gold").fetchall()


def ingest(db, path):
    data = path.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    with db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM batches WHERE digest=?", (digest,)).fetchone():
            return "replay"
        reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig")), strict=True)
        if reader.fieldnames != FIELDS:
            raise ValueError("schema mismatch")
        total = added = rejected = 0
        for total, raw in enumerate(reader, 1):
            if None in raw or None in raw.values():
                raise ValueError(f"schema mismatch at record {total}")
            reason = None
            try:
                row = normalize(raw)
            except ValueError as exc:
                rejected += 1
                reason = str(exc)
            else:
                where = " AND ".join(k + "=?" for k in VERSION)
                previous = db.execute("SELECT * FROM versions WHERE " + where,
                                      [row[k] for k in VERSION]).fetchone()
                values = tuple(row[k] for k in FIELDS)
                if previous and previous != values:
                    raise ValueError("conflicting version at record " + str(total))
                if not previous:
                    db.execute("INSERT INTO versions VALUES (" + ",".join("?" for _ in values) + ")", values)
                    added += 1
            db.execute("INSERT INTO bronze VALUES (?,?,?,?)", (digest, total, json.dumps(raw), reason))
        if total == rejected:
            raise ValueError("no valid records")
        reconcile(db)
        stats = (total, added, rejected, total - added - rejected)
        db.execute("INSERT INTO batches VALUES (?,?,?,?,?,?)", (digest, path.name, *stats))
        return stats


if __name__ == "__main__":
    connection = sqlite3.connect("report.db")
    setup(connection)
    for file in sys.argv[1:] or ["data/full.csv", "data/changes.csv"]:
        print(file, ingest(connection, Path(file)))
    connection.row_factory = sqlite3.Row
    for record in connection.execute("SELECT * FROM gold ORDER BY 1,2,3"):
        print(json.dumps(dict(record)))
    connection.close()
