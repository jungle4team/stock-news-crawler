from datetime import date
from decimal import Decimal
import unittest
from unittest.mock import Mock, patch

from macro import reconcile, sources as src


class HistoricalPointsTests(unittest.TestCase):
    def test_rejects_partial_month_reversed_and_future_windows(self):
        a, b = date(2001, 1, 1), date(2001, 2, 1)
        db, fetch = Mock(), Mock()
        for start, end in ((a.replace(day=2), b), (a, b.replace(day=2)), (a, a),
                           (b, a), (a, date(9999, 1, 1))):
            with self.subTest(start=start, end=end), self.assertRaises(ValueError):
                reconcile.reconcile(db, fetch, "US_CPI", start, end)
        db.execute.assert_not_called()
        fetch.assert_not_called()

    def test_recheck_uses_full_market_source_and_half_open_window(self):
        forex = b"""South Korean Won<table>
            <tr><th>01-JAN-01</th><td>1001</td></tr>
            <tr><th>02-JAN-01</th><td>ND</td></tr>
            <tr><th>03-JAN-01</th><td>1003</td></tr>
            <tr><th>04-JAN-01</th><td>1004</td></tr></table>"""
        wti = b"""WTI Spot Price<table><tr><td class="B6">2001 Jan-01 to Jan-05</td>
            <td>10</td><td></td><td>0</td><td>11</td><td>12</td></tr></table>"""
        bonds = b"""<feed><properties><NEW_DATE>2001-01-03T00:00:00</NEW_DATE>
            <BC_10YEAR>3.25</BC_10YEAR></properties></feed>"""
        for code, raw, value in (("USD_KRW", forex, 1003), ("WTI_SPOT", wti, 0),
                                 ("US_TREASURY_10Y", bonds, Decimal("3.25"))):
            fetch = Mock(return_value=raw)
            point, = reconcile.historical_points(fetch, code, date(2001, 1, 2), date(2001, 1, 4))
            self.assertEqual((point.code, point.day, point.value), (code, date(2001, 1, 3), value))
            self.assertNotIn("tail", fetch.call_args.kwargs)

    def test_replay_includes_last_unchanged_policy_day(self):
        bok = "<table><tr><td>2001</td><td>1월 1일</td><td>2.00</td></tr></table>".encode()
        fed = b"""<h4>2010</h4><table><tr>
            <td>January 1</td><td>0</td><td>0</td><td>0-0.25</td></tr></table>"""
        for code, raw, year in (("KR_BASE_RATE", bok, 2001), ("US_POLICY_RATE", fed, 2010)):
            point, = reconcile.historical_points(Mock(return_value=raw), code,
                                                  date(year, 1, 2), date(year, 1, 3))
            self.assertEqual((point.day, point.effective, point.status),
                             (date(year, 1, 2), date(year, 1, 1), "in_effect"))

    def test_export_recheck_searches_both_titles_for_newer_annex(self):
        def fetch(url):
            if "수출입 동향" in url:
                month, posted = 1, "2001-02-01"
            else:
                month, posted = 2, "2001-03-01"
            return (f'<table><tr><td><a href="/kor/{month}/view">2001년 {month}월 수출입동향</a>'
                    f'{posted}</td></tr></table>').encode()

        day = date(2001, 1, 1)
        point = src.Point("KR_CHIP_EXPORTS", day, Decimal(1123), "USD million", "MOTIR",
                          "https://example.org/annex", "M", report=date(2001, 3, 1))
        with (patch.object(src, "export_pdf", return_value=(b"", point.url)),
              patch.object(src, "chip_report", return_value=[point]) as parse):
            row, = reconcile.historical_points(fetch, point.code, day, date(2001, 2, 1))
        self.assertEqual(row, point)
        parse.assert_called_once_with(b"", date(2001, 2, 1), point.report, point.url)

    def test_export_table_preserves_zero_and_checks_number_grouping(self):
        day = date(2001, 11, 1)
        header = "품목별 수출 추이 (백만 달러) 11월 12월 1월 2월 3월 4월 5월 6월 7월 8월 9월 10월 11월 "
        text = header + "반도체 100,000 0 999 " + "1,234 " * 11 + "(1.0)"
        self.assertEqual(src.chip_row(text, day), [0, 999] + [1234] * 11)
        with self.assertRaisesRegex(ValueError, "semiconductor"):
            src.chip_row(text.replace("999", "9,99"), day)

    def test_export_recheck_prefers_latest_covering_bulletin(self):
        # An annual table ends in December but lacks the previous December.
        day = date(2000, 12, 1)
        november, december = date(2001, 11, 1), date(2001, 12, 1)
        reports = {day: (date(2001, 1, 1), "original"),
                   november: (date(2001, 12, 1), "revised"),
                   december: (date(2002, 1, 1), "annual")}

        def report(raw, month, posted, url):
            first = date(2001, 1, 1) if month == december else day
            return [src.Point("KR_CHIP_EXPORTS", first, Decimal(1234), "USD million",
                              "MOTIR", url, "M", report=posted)]

        with (patch.object(src, "export_reports", return_value=reports),
              patch.object(src, "export_pdf", side_effect=lambda fetch, link: (b"", link)),
              patch.object(src, "chip_report", side_effect=report)):
            point, = reconcile.historical_points(Mock(), "KR_CHIP_EXPORTS", day, date(2001, 1, 1))
        self.assertEqual((point.day, point.url, point.report), (day, "revised", date(2001, 12, 1)))
