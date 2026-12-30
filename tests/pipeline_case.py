"""Opt-in isolated cluster. Never read NEWS_DATABASE_URL or Kafka settings."""

import json
import os
import subprocess
import tempfile
import unittest
import uuid
from datetime import datetime
from pathlib import Path

import psycopg

from news import direct

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = ROOT / 'docs/document-pipeline-v1'


@unittest.skipUnless(os.getenv('TEST_PIPELINE') == '1', 'requires local PostgreSQL tools')
class PipelineCase(unittest.TestCase):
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
        for file in ['schema.sql', 'history.sql']:
            self.db.execute((ROOT / file).read_text())
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))

        self.now = datetime.fromisoformat('2026-12-30T00:00:00Z')
        self.db.execute("SET TIME ZONE 'Asia/Seoul'")

    def one(self, sql):
        return self.db.execute(sql).fetchone()[0]

    def live(self, text='body'):
        direct.store_article(
            self.db, '일보', 'https://example.org/a', 'title', self.now, text, 'IT'
        )

    def insert_news(self, name):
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

    def assert_sample(self, name):
        case = self.samples[name]
        ref = case['collected']['raw_ref']
        row = self.db.execute(
            """SELECT v.input,v.collection_mode,v.document_type,o.payload,o.created_at,o.event_id
               FROM pipeline.document_versions v JOIN pipeline.outbox o
               USING (source,document_id,document_version)
               WHERE v.source=%s AND v.document_id=%s AND v.document_version=%s""",
            (ref['source'], ref['document_id'], ref['document_version']),
        ).fetchone()
        self.assertIsNotNone(row)
        body, mode, kind, event, created, eid = row
        self.validator.validate(event)
        self.assertEqual(uuid.UUID(event['event_id']), eid)
        self.assertEqual(datetime.fromisoformat(event['occurred_at']), created)
        self.assertEqual(
            event, dict(case['collected'], event_id=str(eid), occurred_at=event['occurred_at'])
        )
        self.assertEqual(
            (body, mode, kind),
            (case['request']['input'], event['collection_mode'], ref['document_type']),
        )
