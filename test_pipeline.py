import csv
import sqlite3
import tempfile
import unittest
from pathlib import Path

from pipeline import ROOT, setup, ingest
from contract import FIELDS, MONEY, normalize


class PipelineTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        setup(self.db)
        self.full = ROOT / "data/full.csv"
        self.changes = ROOT / "data/changes.csv"
        self.stats = ingest(self.db, self.full)
        with self.full.open() as f:
            self.first = next(csv.DictReader(f))
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "batch.csv"

    def send(self, *rows):
        with self.path.open("w", newline="") as f:
            writer = csv.DictWriter(f, FIELDS)
            writer.writeheader()
            writer.writerows(rows)
        return ingest(self.db, self.path)

    def result(self):
        return self.db.execute("SELECT * FROM gold ORDER BY 1,2,3").fetchall()

    def test_audit(self):
        raw, added, rejected, duplicate = self.stats
        self.assertEqual((raw, rejected, duplicate), (added + 2, 1, 1))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM bronze WHERE reason IS NOT NULL").fetchone()[0], 1)

    def test_replay(self):
        before = self.result()
        self.assertEqual(ingest(self.db, self.full), "replay")
        self.assertEqual(self.result(), before)

    def test_bad_money(self):
        for value in ("", "NaN", "-3", "2.999", "1e4"):
            with self.assertRaises(ValueError):
                normalize({**self.first, MONEY[0]: value})

    def test_invalid_timestamp(self):
        with self.assertRaises(ValueError):
            normalize(dict(self.first, modified="2026-02-30T00:00:00Z"))

    def test_stale(self):
        ingest(self.db, self.changes)
        before = self.result()
        self.send(dict(self.first, modified="2020-01-01T00:00:00Z"))
        self.assertEqual(self.result(), before)

    def test_sequence(self):
        before = self.result()
        self.send({**self.first, MONEY[0]: "70000", "seq": "10"},
                  {**self.first, MONEY[0]: "80000", "seq": "2"})
        self.assertNotEqual(self.result(), before)
        self.assertEqual(self.db.execute("SELECT MAX(" + MONEY[0] + ") FROM silver").fetchone()[0], 7000000)

    def test_historical_conflict_rolls_back(self):
        ingest(self.db, self.changes)
        counts = lambda: [self.db.execute("SELECT COUNT(*) FROM " + t).fetchone()[0]
                          for t in ("versions", "bronze", "batches")]
        previous = counts()
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.send(dict(self.first, seq="3"), {**self.first, MONEY[0]: "99999"})
        self.assertEqual(counts(), previous)

    def test_bad_header(self):
        self.path.write_text("wrong\n1\n")
        with self.assertRaisesRegex(ValueError, "schema"):
            ingest(self.db, self.path)

    def test_all_invalid(self):
        with self.assertRaisesRegex(ValueError, "no valid"):
            self.send(dict(self.first, modified="bad"))

    def test_coordinated_correction(self):
        ingest(self.db, self.changes)
        self.assertEqual(self.result(), [('2026-01', 'D1', 'Engineering', 2, 54, 8800000, 1000000, 7800000), ('2026-01', 'D2', 'Operations', 1, 31, 1000000, 100000, 900000), ('2026-02', 'D1', 'Engineering', 1, 28, 6000000, 800000, 5200000)])

    def test_missing_reference(self):
        with self.assertRaisesRegex(ValueError, "unmatched"):
            self.send(dict(self.first, seq="2", department_id="unknown"))

    def test_february_attendance(self):
        with self.assertRaises(ValueError):
            normalize(dict(self.first, period="2026-02", days_paid="29"))

    def test_deductions(self):
        with self.assertRaisesRegex(ValueError, "negative"):
            normalize(dict(self.first, tax="80000"))

    def test_structural_drift_rolls_back_mixed_batch(self):
        before = self.db.execute("SELECT COUNT(*) FROM versions").fetchone()
        good = [self.first[k] for k in FIELDS]
        good[-1] = "72"
        for broken in (good + ["extra"], good[:-1]):
            with self.path.open("w", newline="") as stream:
                csv.writer(stream).writerows([FIELDS, good, broken])
            with self.assertRaisesRegex(ValueError, "schema"):
                ingest(self.db, self.path)
            self.assertEqual(self.db.execute("SELECT COUNT(*) FROM versions").fetchone(), before)

    def test_decimal_cents_are_exact(self):
        self.assertEqual(normalize({**self.first, MONEY[-1]: "0.29"})[MONEY[-1]], 29)

    def test_days_must_be_ascii_digits(self):
        for value in ("1_2", "+5", "１２"):
            with self.assertRaises(ValueError):
                normalize(dict(self.first, days_paid=value))
