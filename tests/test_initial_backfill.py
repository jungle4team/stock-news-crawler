import hashlib
import io
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest.mock import patch

import psycopg

from disclosure import documents
from pipeline.backfill import completed_keys, reconcile
from tests.dart_case import DartCase
from tests.pipeline_case import ROOT


class BackfillTests(DartCase):
    def initial(self, keys=()):
        with self.connect() as reader:
            return reconcile(reader, self.db, keys, self.root)

    def test_legacy_samples(self):
        self.db.execute('ALTER TABLE news.news_articles DISABLE TRIGGER article_saved')
        self.insert_news('news_initial')
        self.db.execute('ALTER TABLE news.news_articles ENABLE TRIGGER article_saved')
        doc, path, data = self.filing('dart_correction')
        path.parent.mkdir(parents=True)
        path.write_bytes(data)
        self.db.execute(
            """INSERT INTO disclosure.documents
            (source,filing_id,status,file_path,size_bytes,sha256)
            VALUES ('DART',%s,'saved',%s,%s,%s)""",
            (doc, str(path.relative_to(self.root)), len(data), hashlib.sha256(data).hexdigest()),
        )
        self.assertEqual(self.initial(), (2, 0))
        self.assertEqual(self.initial(), (0, 0))
        self.assert_sample('news_initial')
        self.assert_sample('dart_correction')
        self.assertEqual(self.one('SELECT count(collected_at) FROM pipeline.snapshots'), 0)
        self.assertEqual(self.one('SELECT count(snapshot_created_at) FROM pipeline.snapshots'), 2)

    def test_archive_readiness(self):
        doc, path, data = self.filing()
        self.assertEqual(self.initial(), (0, 0))
        for code in ('014', 'network'):
            documents.save(self.db, doc, path, None, code)
            self.assertEqual(self.initial(), (0, 0))
        documents.save(self.db, doc, path, data, None)
        self.db.execute('DELETE FROM pipeline.outbox')
        path.write_bytes(b'bad')
        self.assertEqual(self.initial(), (0, 1))
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)

    def test_completion_and_snapshot(self):
        self.db.execute('ALTER TABLE news.news_articles DISABLE TRIGGER article_saved')
        self.live()
        self.db.execute('UPDATE news.news_articles SET collection_mode=NULL')
        self.db.execute('ALTER TABLE news.news_articles ENABLE TRIGGER article_saved')
        with self.assertRaises(ValueError):
            self.initial(None)
        keys = completed_keys(io.StringIO('source,document_id,document_version\nPUBLISHER,1,1\n'))
        self.assertEqual(self.initial(keys), (0, 0))
        self.live('new')
        self.assertEqual(self.initial([('PUBLISHER', '1', 1)]), (0, 0))
        self.assertEqual(
            self.db.execute(
                'SELECT document_version,processing_mode,collection_mode FROM pipeline.outbox'
            ).fetchall(),
            [(2, 'REALTIME', None)],
        )

    def test_race(self):
        self.live()
        self.db.execute('DELETE FROM pipeline.outbox')
        barrier = Barrier(2)

        def enqueue(route):
            with self.connect() as conn:
                barrier.wait(timeout=5)
                return conn.execute(
                    'SELECT pipeline.enqueue(s,%s) FROM pipeline.snapshots s', (route,)
                ).fetchone()[0]

        with ThreadPoolExecutor(2) as pool:
            modes = ['REALTIME', 'BACKFILL']
            outcomes = list(pool.map(enqueue, modes))
        self.assertEqual(sum(outcomes), 1)
        before = self.one('SELECT payload FROM pipeline.outbox')
        self.assertEqual(before['processing_mode'], modes[outcomes.index(True)])
        self.initial()
        self.assertEqual(self.one('SELECT payload FROM pipeline.outbox'), before)

    def test_live_during_initial_scan(self):
        doc, path, data = self.filing()
        documents.save(self.db, doc, path, data, None)
        self.db.execute('DELETE FROM pipeline.outbox')

        def during_scan(*args):
            self.live()
            documents.verify(*args)

        with patch('pipeline.backfill.verify', side_effect=during_scan):
            self.assertEqual(self.initial(), (1, 0))
        self.assertEqual(
            self.db.execute("""SELECT source,processing_mode FROM pipeline.outbox
            ORDER BY source""").fetchall(),
            [('DART', 'BACKFILL'), ('PUBLISHER', 'REALTIME')],
        )

    def test_collector_startup_during_archive_verification(self):
        documents.save(self.db, *self.filing(), None)
        self.db.execute('DELETE FROM pipeline.outbox')

        def start_collectors(*args):
            with self.connect() as collector:
                collector.execute("SET lock_timeout = '2s'")
                for script in ('history.sql', 'disclosure/documents.sql'):
                    with self.subTest(script=script):
                        collector.execute((ROOT / script).read_text())
            documents.verify(*args)

        with patch('pipeline.backfill.verify', side_effect=start_collectors) as verify:
            self.assertEqual(self.initial(), (1, 0))
            verify.assert_called_once()

    def test_snapshot_commit_preserves_temp_file_error(self):
        self.db.execute('ALTER TABLE news.news_articles DISABLE TRIGGER article_saved')
        self.live('x' * (256 * 1024))
        self.db.execute('ALTER TABLE news.news_articles ENABLE TRIGGER article_saved')

        with self.connect() as reader:
            # Force the held cursor to spill at COMMIT, without changing database defaults.
            reader.execute("SET work_mem = '64kB'")
            reader.execute('SET temp_file_limit = 0')
            with self.assertRaisesRegex(
                psycopg.errors.ConfigurationLimitExceeded, 'temp_file_limit'
            ):
                reconcile(reader, self.db, (), self.root)
            self.assertEqual(self.one('SELECT count(*) FROM pipeline.snapshots'), 0)
            self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)

            reader.execute('RESET temp_file_limit')
            self.assertEqual(reconcile(reader, self.db, (), self.root), (1, 0))

    def test_invalid_csv_rolls_back_before_registration(self):
        self.live()
        self.db.execute('DELETE FROM pipeline.outbox')
        csv = io.StringIO('source,document_id,document_version\nPUBLISHER,2,1\nDART,invalid,1\n')
        with self.connect() as reader:
            with self.assertRaisesRegex(ValueError, 'invalid completion key at line 3'):
                reconcile(reader, self.db, completed_keys(csv), self.root)
            self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)
            self.assertEqual(reconcile(reader, self.db, (), self.root), (1, 0))

    def test_daily_event_is_preserved_and_unregistered_archive_is_backfilled(self):
        live, path, data = self.filing('dart_correction')
        documents.save(self.db, live, path, data, None, mode='REALTIME')
        first = self.one('SELECT payload FROM pipeline.outbox')

        # A previously collected live archive without an event or completion key.
        prior, path, data = self.filing()
        path.parent.mkdir(parents=True)
        path.write_bytes(data)
        self.db.execute(
            """INSERT INTO disclosure.documents
               (source,filing_id,status,file_path,size_bytes,sha256,collection_mode)
               VALUES ('DART',%s,'saved',%s,%s,%s,'REALTIME')""",
            (prior, str(path.relative_to(self.root)), len(data), hashlib.sha256(data).hexdigest()),
        )

        self.assertEqual(self.initial(), (1, 0))
        self.assertEqual(self.initial(), (0, 0))
        events = dict(self.db.execute('SELECT document_id,payload FROM pipeline.outbox'))
        self.assertEqual(events[live], first)
        self.assertEqual(events[live]['processing_mode'], 'REALTIME')
        self.assertEqual(events[prior]['collection_mode'], 'REALTIME')
        self.assertEqual(events[prior]['processing_mode'], 'BACKFILL')
