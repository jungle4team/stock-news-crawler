import json
import unittest
from datetime import date
from decimal import Decimal

from macro import sources as src
from macro.__main__ import ten_years_before, validate


class MacroTests(unittest.TestCase):
    def test_policy_uses_effective_date_and_previous_level(self):
        fed = b"""<h4>2020</h4><table>
            <tr><td>March 16</td><td>0</td><td>100</td><td>0-0.25</td></tr>
            <tr><td>March 4*</td><td>0</td><td>50</td><td>1.00-1.25</td></tr>
            </table>"""
        rows = list(src.policy("US_POLICY_RATE", "Fed", src.FED, src.fed_changes(fed),
                               date(2020, 3, 15), date(2020, 3, 17)))
        self.assertEqual([p.value for p in rows], [1, 0])
        self.assertEqual(rows[0].effective, date(2020, 3, 4))
        self.assertEqual(rows[1].upper, Decimal("0.25"))
        self.assertEqual(rows[0].status, "in_effect")

    def test_kr_dates(self):
        raw = "<table><tr><td>2018</td><td>11월 30일</td><td>1.75</td></tr></table>"
        self.assertEqual(list(src.bok_changes(raw.encode())),
                         [(date(2018, 11, 30), Decimal("1.75"), None)])
        self.assertEqual(ten_years_before(date(2024, 2, 29)), date(2014, 2, 28))

    def test_bls_gap_and_annual(self):
        payload = {"status": "REQUEST_SUCCEEDED", "Results": {"series": [
            {"seriesID": "CUUR0000SA0", "data": [
                {"year": "2025", "period": "M13", "value": "300"},
                {"year": "2025", "period": "M10", "value": "-"},
                {"year": "2025", "period": "M09", "value": "320.004"}]}]}}
        rows = list(src.bls(json.dumps(payload)))
        self.assertEqual(len(rows), 2)
        self.assertIsNone(rows[0].value)
        self.assertEqual(rows[0].status, "unavailable")
        self.assertEqual(rows[1].value, Decimal("320.004"))

    def test_market_holidays_and_negative_wti(self):
        data = b"""WTI Spot Price<table><tr><td class="B6">2020 Apr-20 to Apr-24</td>
            <td>-36.98</td><td></td><td>15.00</td><td></td><td></td></tr></table>"""
        a, b = src.oil(data)
        self.assertEqual(a.value, Decimal("-36.98"))
        self.assertEqual(b.day, date(2020, 4, 22))
        data = b"""South Korean Won<table><tr><th>1-JAN-24</th><td>ND</td></tr>
            <tr><th>2-JAN-24</th><td>1300.0</td></tr></table>"""
        self.assertEqual([p.day for p in src.exchange_rates(data)], [date(2024, 1, 2)])

    def test_chip_header_and_annual_total(self):
        text = ("품목별 수출 추이 (백만 달러) 11월 12월 1월 2월 3월 4월 5월 6월 7월 8월 9월 10월 11월 "
                "반도체 100,000 " + " ".join(f"{n:,}" for n in range(5000, 5013)) + " (1.2)")
        m = date(2026, 11, 1)
        self.assertEqual(src.chip_row(text, m), list(range(5000, 5013)))
        self.assertIsNone(src.chip_row(text, date(2026, 10, 1)))
        with self.assertRaises(ValueError):
            src.chip_row(text.replace("5,001", ""), m)

    def test_treasury_year_and_duplicate(self):
        xml = b"""<feed xmlns:d="urn:d"><d:properties>
                <d:NEW_DATE>2020-01-03T00:00:00</d:NEW_DATE>
                <d:BC_10YEAR>1.8</d:BC_10YEAR></d:properties></feed>"""
        with self.assertRaises(ValueError):
            list(src.yields(xml, 2019))
        row, = src.yields(xml, 2020)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            validate([row, row], date(2020, 1, 4))
