import gzip
import unittest
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

from news.history import FEEDS, KST, archive_rows, article, metadata, plans, xml_links


class HistoryTests(unittest.TestCase):
    start = datetime(2026, 11, 1, 12, tzinfo=KST)
    end = datetime(2027, 2, 1, 12, tzinfo=KST)

    def test_calendar(self):
        tasks = list(plans(self.start, self.end))
        self.assertEqual({t[0] for t in tasks}, set(FEEDS))
        days = {d for name, kind, _, d in tasks if name == "SBS" and kind == "date"}
        self.assertEqual(len(days), (self.end - self.start).days + 1)
        self.assertEqual((min(days), max(days)), (self.start.date(), self.end.date()))

    def test_xml(self):
        data = b'<urlset xmlns="urn:test"><url><loc>https://example.org/news</loc></url></urlset>'
        self.assertEqual(xml_links(gzip.compress(data)), ["https://example.org/news"])

    def test_metadata(self):
        data = b'<meta property="og:title" content="Title"><meta property="article:modified_time" content="2027-01-01">'
        self.assertEqual(metadata(data, None, None), ("Title", None, None, None))
        data += b'<meta property="article:published_time" content="2026-11-01T12:00:00+09:00">'
        self.assertEqual(metadata(data, None, None), ("Title", self.start, "ARTICLE_META", "SECOND"))

    def test_archive_date_filter(self):
        data = b'<a class="news" href="/endPage.do"><span class="date">2026.11.01 12:00</span></a>'
        self.assertEqual(list(archive_rows(data, "https://example.org", "SBS", self.end.date())), [])
        self.assertEqual(list(archive_rows(data, "https://example.org", "SBS", self.start.date()))[0][1], self.start)

    @patch("news.history.article_section", return_value="IT")
    def test_skip_outside_existing_and_empty(self, section):
        for exists, stamp, expected in [(True, self.start, "existing"),
                                        (False, self.end + timedelta(seconds=1), "outside"),
                                        (False, self.start, "unverified")]:
            db, site = MagicMock(), MagicMock()
            db.execute.return_value.fetchone.return_value = exists
            site.get.return_value = b"<html></html>"
            with patch("news.history.read_page", return_value=(None, None)):
                article(db, site, "SBS", 1, self.start, self.end, ("url", "title", stamp, None))
            self.assertEqual(db.execute.call_args.args[1][0], expected)
            self.assertFalse(any("INSERT INTO" in c.args[0] for c in db.execute.call_args_list))
            if exists:
                site.get.assert_not_called()


class HistoryRulesTests(unittest.TestCase):
    def test_timeout_only_defers_publisher(self):
        import requests
        from news import history
        db, site = MagicMock(), MagicMock(retry_after=0)
        site.load_rules.side_effect = [requests.ConnectTimeout(), requests.ReadTimeout(), None]
        with patch.dict(history._RULES, clear=True), patch.dict(history._RULE_FAILURES, clear=True):
            for delay in (60, 120):
                self.assertFalse(history.history_rules(db, site, 'test', 1))
                self.assertEqual(db.execute.call_count, 2)
                for call in db.execute.call_args_list:
                    sql, args = call.args
                    self.assertEqual(args, (delay, 1, 'test', delay))
                    self.assertNotIn('attempts', sql)
                    self.assertNotIn('failed', sql)
                db.reset_mock()
            self.assertTrue(history.history_rules(db, site, 'test', 1))
            self.assertTrue(history.history_rules(db, site, 'test', 1))
            self.assertEqual(site.load_rules.call_count, 3)
            self.assertNotIn('test', history._RULE_FAILURES)
