import unittest
from datetime import datetime
from unittest.mock import Mock

from news.sources import edaily
from news.sources.archive import headlines
from news.bodies import FEEDS, KST, feed_entries
from news.sources.dated import rows


class OutletTests(unittest.TestCase):
    def test_busan_is_not_scheduled_or_retried(self):
        from news import bodies, history, watch
        from news.classification.sections import DEDICATED
        from news.sources.archive import LAYOUTS, SECTIONS

        name = "부산일보"
        for outlets in (FEEDS, SECTIONS, LAYOUTS, DEDICATED, watch.SINGLE_FEEDS, bodies.ARTICLE_PATHS):
            self.assertNotIn(name, outlets)
        now = datetime(2026, 12, 27, tzinfo=KST)
        self.assertNotIn(name, {row[0] for row in history.plans(now, now)})
        db = Mock()
        bodies.backfill(db, retry=True, publisher=name)
        bodies.retry_urls(db, name)
        db.execute.assert_not_called()

    def test_rss_dates(self):
        data = b"""<rss><channel><item><title>Stock &amp; bonds</title>
        <pubDate>Sun,27 Dec 2026 20:46:59 +0900</pubDate>
        <link>https://example.org/a</link></item><item/></channel></rss>"""
        self.assertEqual(list(feed_entries(data)), [
            ("Stock & bonds", datetime(2026,12,27,20,46,59,tzinfo=KST),"https://example.org/a")])

    def test_title_does_not_include_date(self):
        html = b"""<a href="/item/12"><p class="title-text">Headline
                  <span class="date">2026-12-03 17:30:00</span></p></a>"""
        records = list(rows("한국경제TV", "https://example.org", html))
        self.assertEqual(records[0][0], "Headline")
        self.assertEqual(records[0][1].hour, 17)

    def test_unrelated_hosts_not_collected(self):
        html = b'<li><a href="https://other.test/read/story">Headline</a><span>2026.12.20 09:00</span></li>'
        self.assertEqual(list(rows("더팩트","https://example.org",html)), [])
        self.assertFalse(any("naver.com" in config[0] for config in FEEDS.values()))

    def test_edition(self):
        site = Mock(origin="https://example.org")
        site.get.return_value = b"""[{"NEWS_ID":"000123","MediaCodeNo":257,
        "ConfirmDateFormat03":"2026.12.07","HEADLINE_HTML_DEL":"headline",
        "BODY_HTML":"one<br>two<script>bad()</script>","TotalCnt":1}]"""
        result = list(edaily.editions(site, [datetime(2026,12,7).date()]))
        self.assertIn("newsId=000123", result[0][2])
        self.assertEqual(edaily.body_text(result[0][3]), "one\ntwo")

    def test_archive_date_attribute(self):
        page = b"""<div><h2><a href="/article/123">Headline</a></h2>
        <p><span data-svcdaytime="2026-12-27 08:50"></span></p></div>"""
        self.assertEqual(next(headlines("서울경제",page))[2].text, "2026-12-27 08:50")

class SectionTests(unittest.TestCase):
    def test_today_and_previous_day_in_dated_sources(self):
        from news.direct import listings
        now = datetime(2026,12,27,7,30,tzinfo=KST)
        site = Mock(origin="https://news.tf.co.kr")
        site.get.side_effect = [
            b'<ul><li><a href="/read/economy/1.htm">Short</a><span>2026.12.27 07:00</span></li>'
            b'<li><a href="/read/life/1.htm">Economy</a><span>2026.12.27 07:05</span></li></ul>',
            b'<li><a href="/read/economy/2.htm">Another</a><span>2026.12.26 22:00</span></li>']
        self.assertEqual([r[0] for r in listings(site, "더팩트", now)], ["Short","Another"])

    def test_paged_section_stops_on_repeat(self):
        from news.direct import listings
        now = datetime(2026,12,27,7,30,tzinfo=KST)
        site = Mock(origin="https://www.sportsseoul.com")
        site.get.return_value = b'''<div class="card-body"><h2><a href="/news/read/42">Headline</a></h2>
             <div class="meta"><p class="date">2026.12.27 06:45</p></div></div>'''
        self.assertEqual(list(listings(site,"스포츠서울",now)), [
            ("Headline",now.replace(hour=6,minute=45),site.origin+"/news/read/42")])
        self.assertEqual(site.get.call_count,2)

    def test_all_registered_outlets_have_listings(self):
        from news.sources.archive import SECTIONS
        from news.sources.dated import DATED
        for name, config in FEEDS.items():
            self.assertTrue(len(config)>1 or name in SECTIONS or name in DATED or name == "중앙일보",name)
