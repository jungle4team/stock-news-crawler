"""Opt-in isolated cluster. Never read NEWS_DATABASE_URL or Kafka settings."""

import hashlib
import io
import json
import os
import subprocess
import tempfile
import unittest
import uuid
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from threading import Barrier
from unittest.mock import Mock, patch

import psycopg

from disclosure import documents
from news import bodies, direct, history
from pipeline.backfill import completed_keys, reconcile

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = ROOT / 'docs/document-pipeline-v1'


@unittest.skipUnless(os.getenv('TEST_PIPELINE') == '1', 'requires local PostgreSQL tools')
class PipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from jsonschema import Draft7Validator

        cls.validator = Draft7Validator(json.loads((CONTRACT / 'schema.json').read_text()))
        cls.samples = json.loads((CONTRACT / 'examples.json').read_text())
        temp = tempfile.TemporaryDirectory(dir='/tmp')
        cls.addClassCleanup(temp.cleanup)
        cls.dsn = f'host={temp.name} dbname=postgres user=pipeline_test sslmode=disable'
        pg = ['pg_ctl', '-D', temp.name + '/pg']
        cls.cluster = Path(pg[-1]).resolve()
        subprocess.run(
            [
                'initdb',
                '-D',
                pg[-1],
                '-U',
                'pipeline_test',
                '-A',
                'trust',
                '--no-locale',
                '-E',
                'UTF8',
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        subprocess.run(
            pg
            + [
                '-l',
                temp.name + '/postgres.log',
                '-o',
                f"-c listen_addresses='' -k {temp.name}",
                '-w',
                'start',
            ],
            check=True,
        )
        cls.addClassCleanup(subprocess.run, pg + ['-m', 'fast', '-w', 'stop'], check=True)

    def connect(self):
        return psycopg.connect(self.dsn, autocommit=True)

    def setUp(self):
        self.db = self.enterContext(self.connect())
        self.assertEqual(Path(self.one('SHOW data_directory')).resolve(), self.cluster)
        self.db.execute('DROP SCHEMA IF EXISTS news,disclosure,pipeline CASCADE')
        for file in [
            'schema.sql',
            'history.sql',
            'disclosure/schema.sql',
            'disclosure/documents.sql',
        ]:
            self.db.execute((ROOT / file).read_text())
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(documents, 'ROOT', self.root))
        self.now = datetime.fromisoformat('2026-12-30T00:00:00Z')
        self.db.execute("SET TIME ZONE 'Asia/Seoul'")

    def one(self, sql):
        return self.db.execute(sql).fetchone()[0]

    def live(self, text='body'):
        direct.store_article(
            self.db, '일보', 'https://example.org/a', 'title', self.now, text, 'IT'
        )

    def initial(self, keys=()):
        with self.connect() as reader:
            return reconcile(reader, self.db, keys, self.root)

    def filing(self, sample='dart_original'):
        case = self.samples[sample]
        doc = case['collected']['raw_ref']['document_id']
        body = case['request']['input']
        self.db.execute(
            """INSERT INTO disclosure.filings
            (source,filing_id,corp_code,corp_name,stock_code,market,report_name,
             receipt_date,source_url,raw_data)
            VALUES ('DART',%s,%s,%s,%s,'K',%s,%s,'test','{}')""",
            (
                doc,
                body['corp_code'],
                body['corp_name'],
                body['stock_code'],
                body['report_name'],
                body['receipt_date'],
            ),
        )
        relative = body['archive']['relative_path']
        return doc, self.root / 'data/dart' / relative, (CONTRACT / 'dart' / relative).read_bytes()

    def test_samples(self):
        from pipeline.publisher import publish_one

        self.db.execute('ALTER TABLE news.news_articles DISABLE TRIGGER article_saved')
        for name in ['news_initial', 'news_live']:
            case = self.samples[name]
            a = case['request']['input']
            self.db.execute(
                """INSERT INTO news.news_articles
                (id,source,external_id,title,publisher,url,published_at,content,raw_data)
                OVERRIDING SYSTEM VALUE VALUES (%s,'PUBLISHER',%s,%s,%s,%s,%s,%s,'{}')""",
                (
                    int(case['key'].split(':')[1]),
                    name,
                    a['title'],
                    a['publisher'],
                    a['url'],
                    a['published_at'],
                    a['content'],
                ),
            )
            self.db.execute('ALTER TABLE news.news_articles ENABLE TRIGGER article_saved')
        documents.save(self.db, *self.filing(), None)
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
        producer = Mock()
        for _ in range(4):
            self.assertTrue(publish_one(self.db, producer))
        self.assertFalse(publish_one(self.db, producer))
        expected = {
            self.samples[n]['key']: self.samples[n]
            for n in ('news_live', 'news_initial', 'dart_original', 'dart_correction')
        }
        for call in producer.send.call_args_list:
            case = expected.pop(call.kwargs['key'].decode())
            actual = json.loads(call.kwargs['value'])
            self.validator.validate(actual)
            self.assertEqual(
                call.args[0], 'documents.collected.' + actual['processing_mode'].lower()
            )
            eid = uuid.UUID(actual['event_id'])
            ts = datetime.fromisoformat(actual['occurred_at'])
            self.assertEqual(
                actual,
                dict(case['collected'], event_id=str(eid), occurred_at=actual['occurred_at']),
            )
            result = self.db.execute(
                """SELECT v.input,v.collection_mode,v.document_type,
                o.payload,o.created_at FROM pipeline.document_versions v JOIN pipeline.outbox o
                USING (source,document_id,document_version) WHERE o.event_id=%s""",
                (eid,),
            ).fetchone()
            self.assertEqual(
                result,
                (
                    case['request']['input'],
                    actual['collection_mode'],
                    actual['raw_ref']['document_type'],
                    actual,
                    ts,
                ),
            )
        self.assertFalse(expected)

    def test_rollback_repeat_and_revision(self):
        with self.db.transaction(force_rollback=True):
            self.live()
            self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 1)
        for table in ['news.news_articles', 'pipeline.document_versions', 'pipeline.outbox']:
            self.assertEqual(self.one('SELECT count(*) FROM ' + table), 0)
        for _ in range(10):
            self.live()
        self.db.execute('UPDATE news.news_articles SET crawled_at=now()')
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 1)
        self.live('changed')
        self.db.execute("UPDATE news.news_articles SET title='new'")
        self.assertEqual(
            self.one("""SELECT array_agg(input->>'content' ORDER BY document_version)
            FROM pipeline.document_versions"""),
            ['body', 'changed', 'changed'],
        )
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 3)

    def test_history_and_first_bodies(self):
        self.db.execute("""INSERT INTO news.news_articles
            (source,external_id,title,publisher,url,published_at,raw_data,collection_mode,content_url)
            VALUES ('NAVER','a','a','p','a',now(),'{}',NULL,NULL),
                   ('NAVER','b','b','p','b',now(),'{}','REALTIME','b')""")
        bodies.persist(self.db, [('saved', 'hello', 'a', True, 1)])
        site = Mock()
        site.get.return_value = b'<html></html>'
        with (
            patch('news.history.article_section', return_value='IT'),
            patch('news.history.read_article', return_value='hello'),
        ):
            for url in ('b', 'c'):
                history.article(
                    self.db,
                    site,
                    'SBS',
                    1,
                    self.now,
                    self.now + timedelta(days=1),
                    (url, 'title', self.now, None),
                )
        self.assertEqual(
            self.db.execute("""SELECT source,collection_mode,processing_mode
            FROM pipeline.outbox ORDER BY document_id""").fetchall(),
            [
                ('NAVER', None, 'REALTIME'),
                ('NAVER', 'REALTIME', 'BACKFILL'),
                ('PUBLISHER', 'BACKFILL', 'BACKFILL'),
            ],
        )

    def test_interruption_corruption_and_changed_archive(self):
        doc, path, data = self.filing()
        for code in ['014', 'network']:
            documents.save(self.db, doc, path, None, code)
        with self.assertRaises(zipfile.BadZipFile):
            documents.save(self.db, doc, path, data[:-12], None)
        self.assertEqual(self.initial(), (0, 0))
        with self.db.transaction(force_rollback=True):
            documents.save(self.db, doc, path, data, None)
        self.assertTrue(path.exists())
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)
        session = Mock()
        recovered, error = documents.download(session, 'test', doc, path)
        session.get.assert_not_called()
        documents.save(self.db, doc, path, recovered, error)
        changed = io.BytesIO()
        with zipfile.ZipFile(changed, 'w') as z:
            z.writestr(doc + '.xml', '<changed/>')
        with self.db.transaction(force_rollback=True):
            documents.save(self.db, doc, path, changed.getvalue(), None)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 1)
        documents.recover(self.db, doc, hashlib.sha256(changed.getvalue()).hexdigest(), 'BACKFILL')
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 2)
        for _ in range(10):
            documents.save(self.db, doc, path, changed.getvalue(), None)
        self.assertEqual(path.read_bytes(), data)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 2)
        latest = self.root / self.one('SELECT file_path FROM disclosure.documents')
        self.assertEqual(latest.read_bytes(), changed.getvalue())
        self.db.execute('DELETE FROM pipeline.outbox')
        latest.write_bytes(b'bad')
        self.assertEqual(self.initial(), (1, 1))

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

    def test_lost_ack_and_restart(self):
        from pipeline.publisher import publish_one

        self.live()
        producer = Mock()
        producer.send.return_value.get.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            publish_one(self.db, producer)
        self.live('during outage')
        self.assertEqual(self.one('SELECT count(published_at) FROM pipeline.outbox'), 0)
        restarted = Mock()
        with self.connect() as db, db.transaction(force_rollback=True):
            publish_one(db, restarted)
        with self.connect() as db:
            self.assertTrue(publish_one(db, restarted))
            self.assertTrue(publish_one(db, restarted))
            self.assertFalse(publish_one(db, restarted))
        self.assertEqual(restarted.send.call_args_list[:2], [producer.send.call_args] * 2)
        self.assertEqual(self.one('SELECT count(published_at) FROM pipeline.outbox'), 2)

    def test_direct_first_fill(self):
        text = '가나다라마바사아자차카타파하' * 20
        self.db.execute(
            """INSERT INTO news.news_articles
            (source,external_id,title,publisher,url,published_at,raw_data,collection_mode,summary)
            VALUES ('NAVER','a','title','일보','a',%s,'{}',NULL,%s)""",
            (self.now, text[:60]),
        )
        self.live(text)
        self.assertEqual(
            self.db.execute("""SELECT source,document_id,collection_mode,processing_mode
            FROM pipeline.outbox""").fetchall(),
            [('NAVER', '1', None, 'REALTIME')],
        )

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

    def test_publisher_configuration(self):
        from pipeline import publisher

        self.live()
        with (
            patch.dict(os.environ, NEWS_DATABASE_URL=self.dsn, KAFKA_BOOTSTRAP_SERVERS='test'),
            patch.object(publisher, 'KafkaProducer') as producer,
        ):
            publisher.run(True)
            self.assertEqual(producer.call_args.kwargs['acks'], 'all')
            producer.return_value.send.return_value.get.assert_called_once()
        self.assertEqual(self.one('SELECT count(published_at) FROM pipeline.outbox'), 1)
