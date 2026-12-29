import threading
import unittest
from datetime import datetime, timedelta
from unittest.mock import MagicMock, patch

from news import history as h
from monitor import history_forecast

NOW = datetime(2026, 10, 1, 12, tzinfo=h.KST)


class SchedulingTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(h, 'FEEDS', {name: (name,) for name in 'abc'}))
        self.enterContext(patch.object(h, 'SLOTS', 2))
        self.enterContext(patch.dict(h._NEXT_REQUEST, clear=True))

    def test_busy_origin_and_future_deadline(self):
        h.FEEDS['b'] = h.FEEDS['a']
        pending = {n: h.Backlog(NOW, 10, NOW) for n in 'abc'}
        pending['c'].due = NOW + timedelta(seconds=30)
        self.assertEqual(h.choose(pending, set(), NOW), ['a'])
        self.assertEqual(h.choose(pending, {'a'}, NOW), [])
        self.assertEqual(h.choose(pending, {'a'}, pending['c'].due), ['c'])

    def test_backlog_age_rate_and_fairness(self):
        pending = {n: h.Backlog(NOW, 10000, NOW) for n in 'ab'}
        pending['c'] = h.Backlog(NOW, 1, NOW)
        pending['a'].seconds_per_job = 2
        self.assertGreater(pending['a'].priority(NOW), pending['b'].priority(NOW))
        pending['b'].oldest -= timedelta(hours=2)
        self.assertGreater(pending['b'].priority(NOW), pending['a'].priority(NOW))
        self.assertEqual(h.choose(pending, set(), NOW), ['b', 'a'])
        self.assertTrue(any('c' in h.choose(pending, set(), NOW) for _ in range(12)))

    def test_reuse_slot_before_slow_worker_returns(self):
        started, reused = threading.Event(), threading.Event()
        results = []
        def worker(name, *args):
            if name == 'a':
                started.set()
                results.append(reused.wait(3))
            elif name == 'b':
                started.wait(2)
            else:
                reused.set()
            return 1
        def pending(db, run, names=None):
            past = NOW.replace(year=2000)
            return {} if names else {n: h.Backlog(past, 1, past) for n in 'abc'}
        with patch.object(h, 'backlogs', pending), patch.object(h, 'worker', worker), \
             patch.object(h, 'live', return_value=False), patch('builtins.print'):
            h.dispatch(None, 1, NOW, NOW)
        self.assertEqual(results, [True])

    def test_live_lock_prevents_requests_and_retains_spacing(self):
        site = MagicMock(origin='https://a', next_request=91.25)
        with patch.object(h, 'Publisher', return_value=site), patch.object(h, 'database'), \
             patch.object(h, 'live', return_value=True), patch.object(h, 'history_rules') as rules:
            h._NEXT_REQUEST[site.origin] = 93.5
            h.worker('a', 1, NOW, NOW)
            rules.assert_not_called()
            self.assertEqual(site.next_request, 93.5)
            self.assertEqual(h._NEXT_REQUEST[site.origin], 93.5)
            site.session.get.assert_not_called()

    def test_delay_and_denied_url_before_http(self):
        from news import bodies
        site = h.Publisher('a.invalid')
        self.addCleanup(site.session.close)
        site.rules = MagicMock()
        site.rules.crawl_delay.return_value = 2
        site.next_request = 6
        site.session.get = MagicMock()
        site.session.get.return_value.is_redirect = False
        site.session.get.return_value.status_code = 200
        with patch.object(bodies, 'time') as clock:
            clock.monotonic.side_effect = [5, 6, 6, 6.1]
            site.get('https://a.invalid/ok')
            clock.sleep.assert_called_once_with(1)
            self.assertEqual(site.next_request, 8)
            site.rules.can_fetch.return_value = False
            with self.assertRaises(PermissionError):
                site.get('https://a.invalid/denied')
            self.assertEqual(site.session.get.call_count, 1)

    def test_cooldown_never_shortens_retry_after(self):
        db, site = MagicMock(), MagicMock(stopped=True, retry_after=3600)
        db.execute.return_value.fetchone.return_value = (True,)
        with patch.object(h, 'Publisher', return_value=site), patch.object(h, 'database') as connect, \
             patch.object(h, 'live', return_value=False), patch.object(h, 'history_rules', return_value=True):
            connect.return_value.__enter__.return_value = db
            h.worker('a', 1, NOW, NOW)
        for call in db.execute.call_args_list[-2:]:
            self.assertIn('next_try <', call.args[0])
            self.assertGreaterEqual(call.args[1][0], 3600)


class DateTests(unittest.TestCase):
    def test_dates_conservative(self):
        cases = [
            ('2026-10-01T03:00:00Z', NOW), ('2026-10-01T12:00:00+09:00', NOW),
            ('2026-10-01T12:00:00', None), ('2026-10-01', None),
            ('bad', None), ('2026-02-30T10:00:00Z', None),
            ('2026-10-01T12:00:00-00:00', None)]
        for raw, expected in cases:
            with self.subTest(raw=raw):
                xml = f"""<urlset xmlns:n="http://www.google.com/schemas/sitemap-news/0.9">
                    <url><loc>https://a/news</loc><n:news><n:publication_date>{raw}</n:publication_date>
                    </n:news><lastmod>2020-01-01</lastmod></url></urlset>"""
                self.assertEqual(list(h.sitemap_rows(xml.encode()))[0][1], expected)

    def test_boundary_missing_lastmod_and_wrong_namespace(self):
        site = MagicMock(origin="https://a", stopped=False)
        site.get.return_value = b"""<urlset xmlns:n="http://www.google.com/schemas/sitemap-news/0.9">
          <url><loc>https://a/start</loc><n:news><n:publication_date>2026-10-01T03:00:00Z</n:publication_date></n:news></url>
          <url><loc>https://a/end</loc><n:news><n:publication_date>2026-10-01T04:00:00Z</n:publication_date></n:news></url>
          <url><loc>https://a/old</loc><n:news><n:publication_date>2026-10-01T02:59:59Z</n:publication_date></n:news></url>
          <url><loc>https://a/modified</loc><lastmod>2020-01-01</lastmod></url>
          <url><loc>https://a/unknown</loc></url>
          <url><loc>https://a/wrong</loc><publication_date>2025-01-01T00:00:00Z</publication_date></url>
          </urlset>"""
        for name in ('KBS', 'fixture'):
            db = MagicMock()
            h.scan(db,site,name,1,NOW,NOW+timedelta(hours=1),(1,'xml','/map',NOW.date(),1,None))
            rows = db.cursor.return_value.__enter__.return_value.executemany.call_args.args[1]
            self.assertEqual([r[2].split('/')[-1] for r in rows], ['start','end','modified','unknown','wrong'])


class ForecastTests(unittest.TestCase):
    def test_slowest_and_insufficient(self):
        rows = [dict(mode='history', publisher=n, completed=c, waiting=w)
                for n,c,w in [('a',20,100),('b',1000,200),('c',1,300)]]
        self.assertEqual(history_forecast(rows),dict(publisher='a',seconds=18000,insufficient=1))
        rows[1]['deferred_until'] = 20000
        self.assertEqual(history_forecast(rows)['seconds'],20000)
        self.assertIsNone(history_forecast([]))
