import unittest
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

from macro.releases import CATALOG, read_events
from macro.sources import month_shift


class PublicationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.events = {(code, key): stamp for code, key, stamp in read_events()}

    def test_months_and_shutdown_gap(self):
        months = {month_shift(date(2016, 12, 1), n) for n in range(120)}
        for code in ("KR_CHIP_EXPORTS", "US_UNEMPLOYMENT", "US_CPI"):
            keys = {key for name, key in self.events if name == code}
            expected = months if code == "KR_CHIP_EXPORTS" else months - {date(2025, 10, 1)}
            self.assertEqual(keys & months, expected)
        delayed = self.events["US_UNEMPLOYMENT", date(2025, 9, 1)]
        self.assertEqual(delayed.isoformat(), "2025-11-20T08:30:00-05:00")

    def test_decision_precedes_effective_day(self):
        fed = self.events["US_POLICY_RATE", date(2020, 3, 16)]
        bok = self.events["KR_BASE_RATE", date(2020, 3, 17)]
        self.assertEqual(fed.isoformat(), "2020-03-15T17:00:00-04:00")
        self.assertEqual(bok.isoformat(), "2020-03-16T17:08:00+09:00")

    def test_local_publication_hours(self):
        seoul = ZoneInfo("Asia/Seoul")
        for month, expected in [(1, 22), (7, 21)]:
            stamp = self.events["US_CPI", date(2024, month, 1)].astimezone(seoul)
            self.assertEqual((stamp.hour, stamp.minute), (expected, 30))
        chip = self.events["KR_CHIP_EXPORTS", date(2023, 4, 1)]
        self.assertEqual(chip, datetime(2023, 5, 1, 10, tzinfo=seoul))

    def test_invalid_evidence_never_accepted(self):
        header, first, *_ = CATALOG.read_text(encoding="utf-8").splitlines()
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "events.csv"
            for invalid in (first + "\n" + first, first.replace("+09:00", ""),
                            first.replace("+09:00", "-04:00"),
                            first.replace("www.bok.or.kr", "example.org")):
                path.write_text(header + "\n" + invalid, encoding="utf-8")
                with self.assertRaises(ValueError):
                    list(read_events(path))
