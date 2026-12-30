from datetime import timedelta
from unittest.mock import Mock, patch

from news import bodies, history
from tests.pipeline_case import PipelineCase


class NewsOutboxTests(PipelineCase):
    def test_live_contract(self):
        self.insert_news('news_live')
        self.assert_sample('news_live')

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
                ('NAVER', None, 'BACKFILL'),
                ('NAVER', 'REALTIME', 'BACKFILL'),
                ('PUBLISHER', 'BACKFILL', 'BACKFILL'),
            ],
        )

    def test_body_recovery_is_backfill_only_for_its_transaction(self):
        self.live()
        rows = self.db.execute(
            """INSERT INTO news.news_articles
               (source,external_id,title,publisher,url,published_at,raw_data,collection_mode)
               SELECT 'NAVER',n::text,'old','일보','old/'||n,now()-interval '1 year','{}','REALTIME'
               FROM generate_series(1,5) n RETURNING id,url"""
        ).fetchall()
        bodies.persist(self.db, [('saved', 'recovered', url, True, i) for i, url in rows])
        self.live('revision')
        self.assertEqual(
            self.db.execute("""SELECT collection_mode,processing_mode,payload->>'processing_mode'
                FROM pipeline.outbox WHERE source='NAVER'""").fetchall(),
            [('REALTIME', 'BACKFILL', 'BACKFILL')] * 5,
        )
        self.assertEqual(
            self.one("""SELECT processing_mode FROM pipeline.outbox
                WHERE source='PUBLISHER' AND document_version=2"""),
            'REALTIME',
        )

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

    def test_queue_completion_and_event_commit_together(self):
        self.db.execute(
            """INSERT INTO news.publisher_queue(url,publisher,title,title_key,published_at,error)
               VALUES ('https://example.org/a','일보','title','title',%s,'previous failure')""",
            (self.now,),
        )
        queue = """SELECT article_id, processed_at, reused, error, attempts
                   FROM news.publisher_queue"""
        before = self.db.execute(queue).fetchone()
        with self.db.transaction(force_rollback=True):
            self.live()
            self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 1)
        self.assertEqual(self.db.execute(queue).fetchone(), before)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)

        self.live()
        saved = self.db.execute(queue).fetchone()
        self.assertIsNotNone(saved[1])
        self.assertEqual(saved[2:], (False, None, 1))
        self.assertEqual(self.one('SELECT document_id FROM pipeline.outbox'), str(saved[0]))
        self.live()
        self.assertEqual(self.db.execute(queue).fetchone(), saved)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 1)
