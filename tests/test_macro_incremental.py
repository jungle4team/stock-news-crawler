from datetime import date, datetime
import json
import unittest
from unittest.mock import MagicMock, Mock, patch

from macro import incremental as job, publication, schedule, sources as src


class IncrementalTests(unittest.TestCase):
    def test_daily_launchagent_is_separate_from_full_import(self):
        spec = schedule.specification()
        self.assertEqual(spec["StartCalendarInterval"],
                         [{"Hour": 9, "Minute": 0}, {"Hour": 13, "Minute": 0}])
        self.assertEqual(spec["ProgramArguments"][-2:], ["-m", "macro.incremental"])
        self.assertFalse(spec.get("RunAtLoad"))
        self.assertEqual(len(set(job.CODES)), 8)
        self.assertIn("USD_KRW", job.CODES)

    def test_new_forex_days_and_unchanged_repeat(self):
        raw = b"""<table><tr><th>30-DEC-26</th><td>1388</td></tr>
                <tr><th>31-DEC-26</th><td>1390</td></tr>
                <tr><th>1-JAN-27</th><td>ND</td></tr>
                <tr><th>4-JAN-27</th><td>1400</td></tr></table>"""
        fetch = Mock(return_value=raw)
        now = datetime(2027, 1, 5, 9, tzinfo=job.KST)
        rows = job.prepare(fetch, "USD_KRW", date(2026, 12, 31), now, {})
        self.assertEqual([(r[1], r[4], r[-1]) for r in rows], [(date(2027, 1, 4), 1400, None)])
        self.assertIn("tail", fetch.call_args.kwargs)
        self.assertEqual(job.prepare(fetch, "USD_KRW", rows[0][1], now, {}), [])
        with self.assertRaisesRegex(ValueError, "overlap"):
            job.prepare(fetch, "USD_KRW", date(2026, 11, 1), now, {})

    def test_wti_only_returns_the_new_days_of_a_week(self):
        raw = b"""<table><tr><td class="B6">2020 Apr-20 to Apr-24</td>
            <td>-36.98</td><td></td><td>15.00</td><td></td><td></td></tr></table>"""
        new = job.market_points(Mock(return_value=raw), "WTI_SPOT",
                                date(2020, 4, 20), date(2020, 4, 23))
        self.assertEqual([p.day for p in new], [date(2020, 4, 22)])

    def test_morning_does_not_preempt_afternoon_rate_decision(self):
        first = "<tr><td>2026</td><td>11월 26일</td><td>3.25</td></tr>"
        change = "<tr><td>2027</td><td>1월 20일</td><td>3.00</td></tr>"
        now = datetime(2027, 1, 20, 9, tzinfo=job.KST)
        fetch = Mock(return_value=f"<table>{first}</table>".encode())
        stamp = now.replace(hour=10, minute=30)
        times = {("KR_BASE_RATE", now.date()): stamp}
        yesterday = date(2027, 1, 19)
        self.assertEqual(job.prepare(fetch, "KR_BASE_RATE", yesterday, now, times), [])
        fetch.return_value = f"<table>{change}{first}</table>".encode()
        self.assertEqual(job.prepare(fetch, "KR_BASE_RATE", yesterday, now, times), [])
        row, = job.prepare(fetch, "KR_BASE_RATE", yesterday, now.replace(hour=13), times)
        self.assertEqual((row[1], row[4], row[-1]), (now.date(), 3, stamp))

    def test_no_monthly_request_before_next_reference_period(self):
        fetch = Mock(side_effect=AssertionError("not due"))
        for code in ("US_CPI", "US_UNEMPLOYMENT", "KR_CHIP_EXPORTS"):
            self.assertEqual(list(job.new_points(fetch, code, date(2026, 11, 1),
                                                date(2026, 12, 28), {})), [])
        fetch.assert_not_called()

    def test_bls_late_release_and_year_boundary(self):
        raw = {"status": "REQUEST_SUCCEEDED", "Results": {"series": [
            {"seriesID": "CUUR0000SA0", "data": [
                {"period": "M13", "year": "2026", "value": "11"},
                {"period": "M12", "year": "2026", "value": "11.1"},
                {"period": "M11", "year": "2026", "value": "9"}]}]}}
        fetch = Mock(return_value=json.dumps(raw))
        pts = list(job.new_points(fetch, "US_CPI", date(2026, 11, 1), date(2027, 1, 14), {}))
        self.assertEqual([p.day for p in pts], [date(2026, 12, 1)])
        self.assertEqual(fetch.call_args.args[1]["startyear"], "2026")
        self.assertEqual(fetch.call_args.args[1]["endyear"], "2026")
        bulletin = b"""<pre>Transmission of material in this release is embargoed until
              8:30 a.m. (ET) Wednesday, January 13, 2027
              CONSUMER PRICE INDEX - DECEMBER 2026</pre>"""
        stamp = publication.find_time(Mock(return_value=bulletin), pts[0])
        self.assertEqual(stamp.astimezone(job.KST).hour, 22)
        self.assertIsNone(publication.find_time(
            Mock(return_value=bulletin.replace(b"DECEMBER", b"NOVEMBER")), pts[0]))

    def test_year_end_exports_exclude_annual_total(self):
        header = "품목별 수출 추이 (백만 달러) " + " ".join(f"{i}월" for i in range(1, 13))
        values = " ".join(f"{v:,}" for v in range(1001, 1013))
        data = f"{header} 연간 반도체 15,000 {values} 12,078 (30.0)"
        day = date(2025, 12, 1)
        self.assertEqual(src.chip_row(data, day), list(range(1001, 1013)))
        html = """<table><tr><td><a href="/kor/m/123/view">2025년 연간 및 12월 수출입 동향</a>
                2026-01-01</td></tr></table>"""
        self.assertIn(day, src.export_reports(Mock(return_value=html.encode()), day, day, recent=True))

    def test_treasury_only_requests_missing_months(self):
        def fetch(url):
            day = "2026-12-31" if url.endswith("202612") else "2027-01-04"
            return (f"<feed><properties><NEW_DATE>{day}</NEW_DATE>"
                    "<BC_10YEAR>3.5</BC_10YEAR></properties></feed>").encode()
        client = Mock(side_effect=fetch)
        records = list(job.new_points(client, "US_TREASURY_10Y", date(2026, 12, 30),
                                      date(2027, 1, 5), {}))
        self.assertEqual(len(records), 2)
        self.assertEqual([c.args[0].split("=")[-1] for c in client.call_args_list],
                         ["202612", "202701"])

    def test_failure_is_isolated_and_lock_is_released(self):
        db = MagicMock()
        db.execute.return_value.fetchall.return_value = [
            (code, date(2026, 11, 1), None, None) for code in job.CODES]
        with patch.object(job, "prepare", side_effect=[ValueError("offline")] + [[]] * 7) as prepare:
            with self.assertLogs("macro", level="ERROR"):
                self.assertEqual(job.update(db, Mock(), datetime.now(job.KST)), (0, 1))
            self.assertEqual(prepare.call_count, 8)
        self.assertIn("pg_advisory_unlock", db.execute.call_args.args[0])

    def test_overlapping_run_skips_all_network_requests(self):
        db = MagicMock()
        db.execute.return_value.fetchone.return_value = (False,)
        fetch = Mock()
        self.assertEqual(job.update(db, fetch, datetime.now(job.KST)), (0, 0))
        fetch.assert_not_called()
