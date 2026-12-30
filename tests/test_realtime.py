"""Realtime collection tests use synthetic pages only."""
import asyncio
from datetime import datetime
import os
import unittest
from unittest.mock import AsyncMock, MagicMock, Mock, patch

from protego import Protego

from news import direct, render, watch
from news.bodies import KST, Publisher, feed_entries, read_feed


TITLE = "반도체 시장 전망"
URL = render.ORIGIN + "/economy/test/"
STAMP = datetime(2026, 12, 27, 9, tzinfo=KST)
PAGE = f'<html><title>{TITLE}</title><meta property="article:section" content="산업">'.encode()
BODY = "이번 분기에는 반도체 수출이 늘고 생산 시설 투자가 확대될 전망이다. " * 12


class RecoveryTests(unittest.TestCase):
    def test_only_empty_public_article_is_a_candidate(self):
        with patch("news.direct.extract", return_value=None):
            self.assertEqual(direct.read_page(PAGE, render.OUTLET, TITLE), (TITLE, ""))
            self.assertIsNone(direct.read_article(PAGE, render.OUTLET, TITLE))
            self.assertEqual(direct.read_page(PAGE, render.OUTLET, "무관한 제목"), (None, None))
            for flag in (b'"isAccessibleForFree": false', "유료회원 전용 기사".encode()):
                self.assertIsNone(direct.read_page(PAGE+flag, render.OUTLET, TITLE)[1])
        with patch("news.direct.extract", return_value="짧은 본문"):
            self.assertIsNone(direct.read_page(PAGE, render.OUTLET, TITLE)[1])

    @patch("news.direct.extract", return_value=BODY)
    def test_page_title_priority_and_listing_check(self, extract):
        meta = f'<meta property="og:title" content="[속보] {TITLE}">'.encode()
        heading = f'<h1><span>{TITLE}</span> 수정</h1>'.encode()
        self.assertEqual(direct.read_page(PAGE + heading + meta, render.OUTLET, TITLE)[0],
                         "[속보] " + TITLE)
        self.assertEqual(direct.read_page(PAGE + heading, render.OUTLET, TITLE)[0],
                         TITLE + " 수정")
        self.assertEqual(direct.read_page(PAGE, render.OUTLET, "[속보] 반도체"), (None, None))
        self.assertEqual(direct.read_page(PAGE, render.OUTLET, "[속보] 다른 기사"), (None, None))
        self.assertEqual(extract.call_count, 2)

    def process(self, documents, browser=True, name=render.OUTLET):
        db = MagicMock()
        connect = MagicMock()
        connect.return_value.__enter__.return_value = db
        db.execute.return_value.fetchall.return_value = [
            (url, TITLE, STAMP, "산업") for url in documents]
        with patch("news.direct.Publisher") as factory, patch("builtins.print"):
            site = factory.return_value
            site.stopped = False
            site.get.side_effect = documents.__getitem__
            return direct.process_outlet(connect, name, drain=True, browser=browser), db

    @patch("news.direct.store_article")
    @patch("news.render.render_batch", new_callable=AsyncMock)
    def test_saves_http_first_and_rechecks_rendered_html(self, browser, save):
        ordinary = URL + "ordinary"
        wrong = URL + "wrong"
        bad = URL + "paid"
        def render_pages(site, pages):
            self.assertEqual(save.call_args.args[2], ordinary)
            self.assertEqual(set(pages), {URL, wrong, bad})
            rendered = PAGE + f'<meta property="og:title" content="[속보] {TITLE}">'.encode()
            return {URL: rendered, wrong: b"<title>other</title>",
                    bad: PAGE+b'"isAccessibleForFree":false'}
        browser.side_effect = render_pages
        with patch("news.direct.extract", side_effect=[None, None, None, BODY, BODY]):
            counts, db = self.process({URL: PAGE, wrong: PAGE, bad: PAGE, ordinary: PAGE})
        self.assertEqual(counts, {"saved": 2, "rendered": 1, "unverified": 2})
        self.assertEqual(save.call_args.args[2], URL)
        self.assertEqual(save.call_args.args[3], "[속보] " + TITLE)
        self.assertEqual(save.call_args.kwargs, {"rendered": True})
        self.assertEqual(db.execute.call_count, 3)

    @patch("news.render.render_batch", new_callable=AsyncMock, return_value={})
    @patch("news.direct.extract", return_value=None)
    def test_budget_other_publishers_and_disabled_mode(self, extract, browser):
        self.process({URL: PAGE}, browser=False)
        self.process({URL: PAGE}, name="이데일리")
        browser.assert_not_awaited()
        pages = {URL+str(i): PAGE for i in range(render.MAX_PAGES+2)}
        counts, _ = self.process(pages)
        self.assertEqual(len(browser.await_args.args[1]), render.MAX_PAGES)
        self.assertEqual(counts, {"unverified": len(pages)})

    def test_no_browser_on_block(self):
        site = Mock(origin=render.ORIGIN, stopped=True)
        self.assertEqual(asyncio.run(render.render_batch(site, {URL: PAGE})), {})

    @unittest.skipUnless(os.environ.get("TEST_CRAWL4AI") == "1", "requires local Chrome and Crawl4AI")
    def test_chrome_replays_documents_and_only_loads_allowed_scripts(self):
        site = Publisher("www.chosun.com")
        self.addCleanup(site.session.close)
        site.rules = Protego.parse("User-agent: *\nDisallow: /private/")
        script = f'document.querySelector("article").textContent="{BODY}"'.encode()
        site.get = Mock(return_value=script)
        page = PAGE + (b'<body><article></article><script src="/pf/fixture.js"></script>'
                       b'<script src="https://example.org/not-allowed.js"></script></body></html>')
        pages = {URL: page, URL+"2/": page, site.origin+"/private/1": page}
        output = asyncio.run(render.render_batch(site, pages))
        self.assertEqual(set(output), {URL, URL+"2/"})
        for document in output.values():
            self.assertIn("반도체 수출", direct.read_article(document, render.OUTLET, TITLE))
        site.get.assert_called_once_with(site.origin+"/pf/fixture.js")


class WatchTests(unittest.TestCase):
    def setUp(self):
        self.site = watch.ScheduledOutlet("한국경제", True)
        self.addCleanup(self.site.session.close)
        self.site.rules = Protego.parse("User-agent: *\nAllow: /")
        self.site.session.get = Mock()
        sleep = patch("news.bodies.time.sleep")
        sleep.start()
        self.addCleanup(sleep.stop)

    def response(self, status, **headers):
        return Mock(is_redirect=False, status_code=status, headers=headers, content=b"<rss/>")

    def test_only_legacy_matching_rounds_sitemap_time(self):
        sitemap = b"""<urlset><url><loc>https://example.org/a</loc><title>Sample</title>
            <publication_date>2026-12-27T00:00:52Z</publication_date></url></urlset>"""
        self.assertEqual(next(feed_entries(sitemap))[1], STAMP.replace(second=52))
        self.assertEqual(next(read_feed(sitemap))[1], STAMP)

    def test_backoff_reset_and_slow_sources(self):
        self.assertNotIn("연합뉴스TV", watch.SINGLE_FEEDS)
        self.assertNotIn("연합뉴스", watch.SINGLE_FEEDS)
        self.assertEqual(self.site.next_delay({"saved": 1}), 30)
        self.assertEqual(self.site.next_delay({"batch_full": 1}), 30)
        self.assertEqual([self.site.next_delay({}) for _ in range(5)], [60, 120, 240, 300, 300])
        self.assertEqual(self.site.next_delay({"saved": 1}), 30)
        slow = watch.ScheduledOutlet("연합뉴스", False)
        self.addCleanup(slow.session.close)
        self.assertEqual(slow.next_delay({"saved": 1}), 300)

    def test_independent_scheduling_without_live_requests(self):
        checked = []
        sources = {name: watch.FEEDS[name] for name in ("한국경제", "연합뉴스TV")}
        def collect(connect, name, **kwargs):
            checked.append(name)
            return {"saved": 1}

        # Fake the delay between rounds, retaining actual worker threads.
        with patch.object(watch, "FEEDS", sources), patch.object(watch, "time") as clock, \
                patch.object(watch, "process_outlet", side_effect=collect):
            clock.monotonic.return_value = 1000
            def tick(delay):
                if clock.monotonic.return_value > 1000:
                    raise KeyboardInterrupt
                self.assertEqual(delay, 30)
                clock.monotonic.return_value += delay
            clock.sleep.side_effect = tick
            with self.assertRaises(KeyboardInterrupt):
                watch.watch(Mock(), ["한국경제"])
        self.assertCountEqual(checked, ["한국경제", "연합뉴스TV", "한국경제"])

    def test_feed_validators_do_not_leak_into_article_requests(self):
        req = self.site.session.get
        req.side_effect = [self.response(200, ETag='"one"', **{"Last-Modified": "yesterday"}),
                           self.response(304), self.response(200)]
        self.site.get(self.site.feed)
        self.assertIsNone(self.site.get(self.site.feed))
        self.assertEqual(req.call_args.kwargs["headers"],
                         {"If-None-Match": '"one"', "If-Modified-Since": "yesterday"})
        self.site.get(self.site.origin+"/news/2")
        self.assertIsNone(req.call_args.kwargs["headers"])

    def test_unchanged_feed_does_not_block_queue(self):
        self.site.refresh_at = float("inf")
        self.site.validators = {"If-None-Match": '"one"'}
        self.site.session.get.return_value = self.response(304)
        db = MagicMock()
        connect = MagicMock()
        connect.return_value.__enter__.return_value = db
        with patch("news.direct.feed_entries") as parse, patch("news.telemetry.record"), patch("builtins.print"):
            direct.process_outlet(connect, "한국경제", live_site=self.site)
        parse.assert_not_called()
        self.assertIn("FROM news.publisher_queue", db.execute.call_args.args[0])

    def test_throttle_and_robots_rules(self):
        self.site.session.get.return_value = self.response(429, **{"Retry-After":"3600"})
        with self.assertRaises(ValueError):
            self.site.get(self.site.feed)
        self.assertEqual(self.site.next_delay({}), 3600)
        with self.assertRaises(PermissionError):
            self.site.get(self.site.feed)
        self.site.session.get.assert_called_once()
        self.site.session.get.return_value = self.response(200)
        self.site.session.get.return_value.content = b"User-agent: *\nDisallow: /"
        self.site.load_rules()
        with self.assertRaises(PermissionError):
            self.site.get(self.site.feed)
