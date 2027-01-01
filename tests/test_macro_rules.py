import json
import unittest
from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal
from unittest.mock import Mock, patch

from macro import incremental as job, publication, sources as src
from macro.__main__ import validate
from macro.rules import INDICATORS, validate_point, validate_release


class ObservationRulesTests(unittest.TestCase):
    def setUp(self):
        self.day = date(2027, 1, 1)
        self.now = datetime(2027, 2, 15, 10, tzinfo=job.KST)
        self.point = src.Point("US_CPI", self.day, Decimal(0), "1982-84=100",
                               "BLS CUUR0000SA0", src.BLS, "M")

    def test_same_rules_for_history_and_incremental(self):
        self.assertEqual(set(INDICATORS), set(job.CODES))
        for field, value in [
                ("unit", "%"), ("frequency", "D"), ("day", self.day.replace(day=2)),
                ("day", self.now), ("code", "OTHER"), ("value", Decimal("NaN")),
                ("effective", self.day), ("upper", Decimal("1"))]:
            point = replace(self.point, **{field: value})
            with self.subTest(field=field), patch.object(job, "new_points", return_value=[point]):
                with self.assertRaises(ValueError):
                    validate([point], self.now.date())
                with self.assertRaises(ValueError):
                    job.prepare(Mock(), "US_CPI", date(2026, 12, 1), self.now, {})

    def test_policy_range_and_only_explicit_missing(self):
        rate = src.Point("US_POLICY_RATE", self.day, Decimal(0), "%", "Fed", src.FED,
                         upper=Decimal("0.25"), effective=self.day)
        validate_point(rate)
        for fields in (dict(upper=None), dict(upper=Decimal("-1")), dict(upper=Decimal("Inf")),
                       dict(effective=None), dict(effective=self.now.date()), dict(value=None)):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                validate_point(replace(rate, **fields))
        with self.assertRaises(ValueError):
            validate_point(src.Point("WTI_SPOT", self.day, None, "USD/barrel", "EIA", src.EIA))

    def test_bls_unavailable_does_not_lookup_a_release_or_hide_zero(self):
        payload = {"status": "REQUEST_SUCCEEDED", "Results": {"series": [
            {"seriesID": "CUUR0000SA0", "data": [
                {"period": "M01", "year": "2027", "value": "0"},
                {"period": "M12", "year": "2026", "value": "-"}]}]}}
        fetch = Mock(return_value=json.dumps(payload))
        times = {("US_CPI", self.day): None}
        gap, zero = job.prepare(fetch, "US_CPI", date(2026, 11, 1), self.now, times)
        self.assertEqual((gap[4], gap[10], gap[-1]), (None, "unavailable", None))
        self.assertEqual((zero[4], zero[10], zero[-1]), (0, "observed", None))
        self.assertEqual(fetch.call_count, 1)
        with self.assertRaisesRegex(ValueError, "month"):
            list(src.bls(json.dumps(payload).replace("M01", "Q01")))

    def test_us_rate_is_carried_only_after_midnight_in_new_york(self):
        raw = b"""<h4>2025</h4><table><tr><td>January 1</td><td>0</td>
            <td>0</td><td>3-3.5</td></tr></table>"""
        times = {("US_POLICY_RATE", date(2025, 1, 1)): None}
        after = date(2025, 1, 30)
        now = datetime(2025, 2, 1, 13, 59, tzinfo=job.KST)
        self.assertEqual(job.prepare(Mock(return_value=raw), "US_POLICY_RATE", after, now, times), [])
        next_day = now.replace(hour=14, minute=0)
        row, = job.prepare(Mock(return_value=raw), "US_POLICY_RATE", after, next_day, times)
        self.assertEqual((row[1], row[6]), (date(2025, 1, 31), date(2025, 1, 1)))

    def test_bls_placeholder_before_verified_release_does_not_advance_marker(self):
        payload = {"status": "REQUEST_SUCCEEDED", "Results": {"series": [
            {"seriesID": "CUUR0000SA0", "data": [{"period": "M01", "year": "2027", "value": "-"}]}]}}
        fetch = Mock(return_value=json.dumps(payload))
        release = datetime.fromisoformat("2027-02-10T08:30:00-05:00")
        times = {("US_CPI", self.day): release}
        args = fetch, "US_CPI", date(2026, 12, 1)
        self.assertEqual(job.prepare(*args, release.replace(minute=29), times), [])
        row, = job.prepare(*args, release, times)
        self.assertEqual((row[4], row[10], row[-1]), (None, "unavailable", None))
        fetch.return_value = json.dumps(payload).replace('"-"', '"0"')
        row, = job.prepare(*args, release, times)
        self.assertEqual((row[4], row[10], row[-1]), (0, "observed", release))

    def test_release_calendar_uses_source_zone_and_dst(self):
        key = date(2027, 7, 1)
        local = datetime.fromisoformat("2027-08-18T15:30:00-04:00")
        validate_release("US_CPI", key, local, local_offset=True)
        validate_release("US_CPI", key, local.astimezone(job.KST))
        with self.assertRaisesRegex(ValueError, "offset"):
            validate_release("US_CPI", key, local.astimezone(job.KST), local_offset=True)
        with self.assertRaisesRegex(ValueError, "timezone"):
            validate_release("US_CPI", key, local.replace(tzinfo=None))
        with self.assertRaisesRegex(ValueError, "month"):
            validate_release("US_CPI", key, datetime.fromisoformat("2027-08-01T02:00:00Z"))
        with self.assertRaisesRegex(ValueError, "timezone"):
            job.prepare(Mock(), "US_CPI", key, self.now.replace(tzinfo=None), {})

    def test_unzoned_bok_pubdate_is_not_host_local_time(self):
        point = src.Point("KR_BASE_RATE", self.day, Decimal(3), "%", "BOK", src.BOK,
                          effective=self.day)
        feed = """<rss><item><pubDate>Fri, 01 Jan 2027 11:00:00</pubDate>
            <description>&lt;p&gt;3.5%에서 3%&lt;/p&gt;</description></item></rss>"""
        self.assertIsNone(publication.bok_time(Mock(return_value=feed.encode()), point))
        verified = feed.replace("11:00:00", "11:00:00 +0900")
        self.assertEqual(publication.bok_time(Mock(return_value=verified.encode()), point),
                         datetime(2027, 1, 1, 11, tzinfo=job.KST))
