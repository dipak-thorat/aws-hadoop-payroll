"""Rebuild the sample and compare the documented queries with SQLite."""
import re
import unittest
from contextlib import closing
from pathlib import Path
import sqlite3
from pipeline import ingest, setup

ROOT = Path(__file__).resolve().parent


def load():
    db = sqlite3.connect(":memory:")
    setup(db)
    for name in ("full.csv", "changes.csv"):
        ingest(db, ROOT / "data" / name)
    return db


def render(db, sql):
    cursor = db.execute(sql)
    header = " | ".join(col[0] for col in cursor.description)
    rows = [" | ".join(map(str, row)) for row in cursor]
    return "\n".join([header] + (rows or ["(0 rows)"]))


class WorkflowOutput(unittest.TestCase):
    def test_project_flow(self):
        guide = (ROOT / "PROJECT_FLOW.md").read_text(encoding="utf-8")
        examples = re.findall(
            r"```sql\n(.*?)\n```\n\n\*\*Observed SQLite output\*\*\n\n```text\n(.*?)\n```",
            guide, re.DOTALL
        )
        self.assertEqual(len(examples), 1)
        with closing(load()) as db:
            db.execute("PRAGMA query_only=ON")
            for query, expected in examples:
                with self.subTest(query=query):
                    self.assertEqual(render(db, query), expected)
            self.assertEqual(render(db, GOLD), EXPECTED)


GOLD = "SELECT * FROM gold ORDER BY period, department_id;"
EXPECTED = """period | department_id | department | employees | paid_days | gross_cents | deductions_cents | net_cents
2026-01 | D1 | Engineering | 2 | 54 | 8800000 | 1000000 | 7800000
2026-01 | D2 | Operations | 1 | 31 | 1000000 | 100000 | 900000
2026-02 | D1 | Engineering | 1 | 28 | 6000000 | 800000 | 5200000"""


if __name__ == "__main__":
    with closing(load()) as connection:
        print(render(connection, GOLD))
    unittest.main()
