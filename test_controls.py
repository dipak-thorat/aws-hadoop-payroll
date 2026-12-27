"""Regression scenarios for the release controls."""
import sqlite3
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent

from pipeline import setup
from month_close import close, window, reconcile

JAN = {("2026-01", "D1"): 7700000, ("2026-01", "D2"): 900000}
FINAL = {**JAN, ("2026-01", "D1"): 7800000, ("2026-02", "D1"): 5200000}


class Controls(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        setup(self.db)
        close(self.db, ROOT / "data/full.csv", JAN)

    def test_restart(self):
        db = self.db
        prior = db.execute("SELECT * FROM released").fetchone()
        with self.assertRaises(RuntimeError):
            close(db, ROOT / "data/changes.csv", FINAL, True)
        self.assertEqual(db.execute("SELECT * FROM released").fetchone(), prior)
        self.assertEqual(close(db, ROOT / "data/changes.csv", FINAL)[1], 13900000)
        self.assertEqual(window(db, "2026-02-03T12:00:00Z")[0], "2026-01-31T12:00:00Z")

    def test_hold_unapproved(self):
        with self.assertRaisesRegex(ValueError, "unapproved"):
            close(self.db, ROOT / "data/changes.csv", JAN)
        with self.assertRaises(ValueError):
            reconcile([("2026-01","D1",1,100,20)], [])

    def test_mask(self):
        self.assertEqual(self.db.execute("SELECT DISTINCT employee_id FROM masked_pay").fetchall(),
                         [("REDACTED",)])

if __name__ == "__main__":
    unittest.main(verbosity=2)
