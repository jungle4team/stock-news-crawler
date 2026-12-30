"""Opt-in, disposable PostgreSQL integration tests. No publisher or user DB access."""
import os
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import psycopg
from news import history, telemetry
from news.database import database

ROOT = Path(__file__).resolve().parents[1]
STAMP = datetime(2026, 10, 1, 12, tzinfo=history.KST)
DAY = timedelta(days=1)


def deliver(db, run, url):
    # Only the publisher response and HTML parsing are fixtures.
    site = Mock(stopped=False)
    site.get.return_value = b'<html><title>Fixture</title></html>'
    history.article(db, site, 'SBS', run, STAMP-DAY, STAMP+DAY, (url, 'Fixture', STAMP, 'IT'))


def fixture_page(data, name, title):
    return title, 'fixture body'


def offline_parser():
    history.article_section = lambda *args: 'IT'
    history.read_page = fixture_page


def interrupted(run, url, directory):
    # Block right after the real INSERT, before the queue update and COMMIT.
    import time
    offline_parser()
    with database() as db:
        if Path(db.execute('SHOW data_directory').fetchone()[0]).resolve() != Path(directory).resolve():
            raise RuntimeError('Wrong child cluster')
        original = db.execute

        def execute(sql, *args, **kwargs):
            result = original(sql, *args, **kwargs)
            if 'INSERT INTO news.news_articles' in sql:
                print('inserted', flush=True)
                time.sleep(30)
            return result
        with patch.object(db, 'execute', execute):
            deliver(db, run, url)


@unittest.skipUnless(os.environ.get("TEST_RECOVERY") == "1", "isolated local PostgreSQL")
class RecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = cls.enterClassContext(tempfile.TemporaryDirectory(prefix='jay-recovery-', dir='/private/tmp'))
        cls.pg = Path(tmp) / 'db'
        cls.tmp = Path(tmp)
        cls.enterClassContext(patch.dict(os.environ, {
            'NEWS_DATABASE_URL': f'host={tmp} dbname=postgres connect_timeout=2',
            'PGHOST': tmp, 'PGPORT': '5432',
        }))
        cls.enterClassContext(patch.object(telemetry, 'DB', cls.tmp / 'metrics.sqlite3'))
        cls.enterClassContext(patch.object(history, 'article_section', lambda *args: 'IT'))
        cls.enterClassContext(patch.object(history, 'read_page', fixture_page))
        subprocess.run(['initdb', '-D', cls.pg, '--auth=trust', '--no-locale', '--encoding=UTF8'],
                       check=True, stdout=subprocess.DEVNULL)
        cls.addClassCleanup(cls.stop)
        cls.start()
        with database() as db:
            if Path(db.execute('SHOW data_directory').fetchone()[0]).resolve() != cls.pg.resolve():
                raise RuntimeError('Wrong test cluster')
            for schema in ('schema.sql', 'history.sql'):
                db.execute((ROOT / schema).read_text())

    @classmethod
    def start(cls):
        subprocess.run(['pg_ctl', '-D', cls.pg, '-l', cls.tmp/'pg.log', '-w', 'start',
                        '-o', f"-h '' -k {cls.tmp} -p 5432"], check=True)

    @classmethod
    def stop(cls):
        if (cls.pg/'postmaster.pid').exists():
            subprocess.run(['pg_ctl', '-D', cls.pg, '-w', '-m', 'fast', 'stop'], check=True)

    def seed(self, count):
        with database() as db:
            self.run_id = db.execute("""INSERT INTO news.history_runs(starts_at, ends_at)
                VALUES (%s,%s) RETURNING id""", (STAMP-DAY, STAMP+DAY)).fetchone()[0]
            self.prefix = f'https://fixture.invalid/{self.run_id}/'
            self.urls = [self.prefix+str(i) for i in range(count)]
            db.execute("""INSERT INTO news.history_queue(run_id,publisher,url,title,stamp)
                SELECT %s,'SBS',url,'Fixture',%s FROM unnest(%s::text[]) AS url""",
                       (self.run_id, STAMP, self.urls))
        return self.urls[0]

    def verify_results(self):
        with database() as db:
            ids = db.execute("""SELECT external_id FROM news.news_articles
                WHERE external_id LIKE %s AND content='fixture body'""", (self.prefix+'%',)).fetchall()
            self.assertCountEqual(self.urls, [i[0] for i in ids])
            queue = db.execute("""SELECT url FROM news.history_queue WHERE run_id=%s
                AND status='saved' AND processed_at>=first_seen_at""", (self.run_id,)).fetchall()
            self.assertCountEqual(self.urls, [i[0] for i in queue])
            print(self._testMethodName, 'verified IDs', len(ids), flush=True)

    def test_worker_killed_before_commit(self):
        url = self.seed(1)
        with subprocess.Popen([sys.executable, '-m', 'tests.test_recovery_local', str(self.run_id), url, str(self.pg)],
                              cwd=ROOT, stdout=subprocess.PIPE, text=True) as worker:
            try:
                self.assertEqual(worker.stdout.readline().strip(), 'inserted')
            finally:
                worker.kill()
                worker.wait(timeout=10)
        with database() as db:
            self.assertEqual(db.execute("SELECT count(*) FROM news.news_articles WHERE external_id=%s",
                                        (url,)).fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT status FROM news.history_queue WHERE url=%s",
                                        (url,)).fetchone()[0], 'pending')
            deliver(db, self.run_id, url)
        self.verify_results()

    def test_database_outage_and_resume(self):
        url = self.seed(1)
        with database() as db:
            self.stop()
            try:
                with self.assertRaises(psycopg.OperationalError):
                    deliver(db, self.run_id, url)
                with self.assertRaises(psycopg.OperationalError):
                    database()
            finally:
                self.start()
        with database() as db:
            self.assertEqual(db.execute("SELECT status FROM news.history_queue WHERE url=%s",
                                        (url,)).fetchone()[0], 'pending')
            deliver(db, self.run_id, url)
        self.verify_results()

    def test_duplicate_delivery(self):
        url = self.seed(1)
        with database() as db:
            for _ in range(3):
                deliver(db, self.run_id, url)
        self.verify_results()

    def test_live_latency_and_duplicate_metrics(self):
        from news.direct import store_article
        from psycopg.rows import dict_row
        from monitor import queue_metrics
        with database() as db:
            url = 'https://fixture.invalid/live'
            db.execute("""INSERT INTO news.publisher_queue(url,publisher,title,title_key,published_at)
                VALUES (%s,'SBS','Fixture','fixture',%s)""", (url, STAMP))
            with db.cursor(row_factory=dict_row) as cur:
                def report():
                    def rows(sql, args):
                        return cur.execute(sql, args).fetchall()
                    return next(r for r in queue_metrics(rows, None) if not r["publisher"])
                self.assertEqual(report()["waiting"], 1)
                store_article(db, 'SBS', url, 'Fixture', STAMP, 'fixture body', 'IT')
                store_article(db, 'SBS', url, 'Fixture', STAMP, 'fixture body', 'IT')
                self.assertEqual(report()["fresh"], 1)
                self.assertEqual(report()["duplicates"], 0)
                self.assertIsNotNone(report()["save_p95"])
                self.assertIsNotNone(report()["discovery_p95"])

    def test_legacy_wait_and_reused_id(self):
        from monitor import queue_metrics
        from psycopg.rows import dict_row
        url = self.seed(1)
        with database() as db, db.cursor(row_factory=dict_row) as cur:
            def rows(sql, args):
                return cur.execute(sql, args).fetchall()
            db.execute("""UPDATE news.history_queue SET first_seen_at=NULL,
                       next_try=now()-interval '1 hour' WHERE url=%s""", (url,))
            before = next(r for r in queue_metrics(rows, self.run_id) if r["mode"]=="history" and not r["publisher"])
            self.assertEqual(before["unknown"], 1)
            self.assertGreaterEqual(before["age"], 3600)
            deliver(db, self.run_id, url)
            after = next(r for r in queue_metrics(rows, self.run_id) if r["mode"]=="history" and not r["publisher"])
            self.assertEqual(after["fresh"], 1)
            self.assertIsNone(after["save_p95"])
            run = db.execute("""INSERT INTO news.history_runs(starts_at,ends_at)
                VALUES (%s,%s) RETURNING id""", (STAMP-DAY, STAMP+DAY)).fetchone()[0]
            db.execute("INSERT INTO news.history_queue(run_id,publisher,url) VALUES (%s,'SBS',%s)", (run,url))
            deliver(db, run, url)
            self.assertEqual(next(r for r in queue_metrics(rows, run) if r["mode"]=="history" and not r["publisher"])["duplicates"], 1)

    def test_burst(self):
        self.seed(1000)
        def batch(urls):
            with database() as db:
                for url in urls:
                    deliver(db, self.run_id, url)
        with ThreadPoolExecutor(12) as pool:
            list(pool.map(batch, [self.urls[i::12] for i in range(12)]))
        self.verify_results()

    def test_publisher_429_and_retry(self):
        url = self.seed(1)
        site = history.Publisher('fixture.invalid')
        self.addCleanup(site.session.close)
        site.rules = Mock()
        site.rules.crawl_delay.return_value = None
        site.session.get = Mock(return_value=Mock(status_code=429, is_redirect=False,
                                                   headers={'Retry-After':'60'}))
        with database() as db:
            history.article(db, site, 'SBS', self.run_id, STAMP-DAY, STAMP+DAY,
                            (url, 'Fixture', STAMP, 'IT'))
            self.assertTrue(site.stopped)
            self.assertEqual(db.execute("""SELECT status,error,next_try>now() FROM news.history_queue
                WHERE url=%s""", (url,)).fetchone(), ('pending','HTTP 429',True))
            db.execute("UPDATE news.history_queue SET next_try=now() WHERE url=%s", (url,))
            deliver(db, self.run_id, url)
        self.verify_results()


if __name__ == '__main__' and len(sys.argv) == 4 and os.environ.get("TEST_RECOVERY") == "1":
    interrupted(int(sys.argv[1]), sys.argv[2], sys.argv[3])
