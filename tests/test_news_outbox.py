from datetime import timedelta
from unittest.mock import Mock, patch

from news import bodies, direct, history
from tests.pipeline_case import PipelineCase


class NewsOutboxTests(PipelineCase):
    def test_retired_publisher_leaves_saved_articles_and_other_jobs_alone(self):
        import crawler

        direct.store_article(self.db, '부산일보', 'saved', 'title', self.now, 'original', 'IT')
        self.db.execute("""
            INSERT INTO news.publisher_queue(url,publisher,title,title_key,published_at,status)
            VALUES ('retry','부산일보','a','a',now(),'request_error'),
                   ('other','KBS','b','b',now(),'pending');
            INSERT INTO news.history_runs(starts_at,ends_at)
            VALUES (now()-interval '1 day',now()), (now()-interval '2 days',now());
            INSERT INTO news.crawl_progress(run_id,publisher,kind,pattern,day)
            VALUES (1,'부산일보','list','/section',current_date);
            INSERT INTO news.history_queue(run_id,publisher,url,status,next_try)
            VALUES (1,'부산일보','later','pending',now()+interval '1 day'),
                   (1,'부산일보','saved','saved',NULL),
                   (2,'부산일보','another','pending',now());
        """)
        with (
            patch('sys.argv', ['crawler.py', '--drain']),
            patch('crawler.database', self.connect),
            patch.object(direct, 'process_outlet') as process,
        ):
            crawler.main()
            process.assert_called_once_with(self.connect, 'KBS', drain=True, browser=True)
        with (
            patch.object(history.telemetry, 'checkpoint') as checkpoint,
            patch.object(history, 'worker') as worker,
            patch('news.history.time.sleep', side_effect=AssertionError('unexpected delay')),
        ):
            history.work(self.db, 1)
            worker.assert_not_called()
            checkpoint.assert_called_once_with(1, 1, 0, 0)
        for table in ('publisher_queue', 'history_queue', 'crawl_progress'):
            self.assertEqual(self.one(f"""SELECT count(*) FROM news.{table}
                WHERE status='unsupported' AND next_try IS NULL"""), 1)
        self.assertTrue(self.one('SELECT finished_at IS NOT NULL FROM news.history_runs WHERE id=1'))
        self.assertEqual(self.one('SELECT status FROM news.history_queue WHERE run_id=2'), 'pending')
        self.assertEqual(self.one('SELECT content FROM news.news_articles'), 'original')
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.snapshots'), 1)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 1)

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

    def collect_history(self, url, text):
        end = self.now + timedelta(days=1)
        run = self.db.execute(
            'INSERT INTO news.history_runs(starts_at,ends_at) VALUES (%s,%s) RETURNING id',
            (self.now, end),
        ).fetchone()[0]
        self.db.execute(
            "INSERT INTO news.history_queue(run_id,publisher,url) VALUES (%s,'일보',%s)",
            (run, url),
        )
        site = Mock()
        site.get.return_value = b'<html></html>'
        with (
            patch('news.history.article_section', return_value='IT'),
            patch('news.history.read_page', return_value=('title', text)),
        ):
            history.article(
                self.db, site, '일보', run, self.now, end, (url, 'title', self.now, None)
            )
        return self.db.execute(
            'SELECT status FROM news.history_queue WHERE run_id=%s AND processed_at IS NOT NULL',
            (run,),
        ).fetchone()[0]

    def test_history_and_first_bodies(self):
        text = '가상기업이 올해 연구개발 계획을 발표했습니다.' * 12
        self.db.execute(
            """INSERT INTO news.news_articles
               (source,external_id,title,publisher,url,published_at,raw_data,
                collection_mode,content_url,summary)
               VALUES ('NAVER','a','a','일보','a',now(),'{}',NULL,NULL,NULL),
                      ('NAVER','b','Title!','일보','b',now(),'{}','REALTIME','b',%s)""",
            (text[:60],),
        )
        bodies.persist(self.db, [('saved', 'hello', 'a', True, 1)])
        for url in ('b', 'c'):
            self.assertEqual(self.collect_history(url, text), 'saved')
        self.assertEqual(self.one('SELECT count(collected_at) FROM pipeline.snapshots'), 3)
        self.assertEqual(
            self.db.execute("""SELECT source,collection_mode,processing_mode
            FROM pipeline.outbox ORDER BY document_id""").fetchall(),
            [
                ('NAVER', None, 'BACKFILL'),
                ('NAVER', 'REALTIME', 'BACKFILL'),
                ('PUBLISHER', 'BACKFILL', 'BACKFILL'),
            ],
        )

    def test_history_rejects_unverified_or_ambiguous_repairs(self):
        text = '가상기업이 올해 연구개발 계획을 발표했습니다.' * 12
        rows = [
            ('NAVER', 'a', 'other title', text[:60], 'wrong-title'),
            ('NAVER', 'b', 'title', '오늘의 날씨와 내일의 기온' * 5, 'wrong-summary'),
            ('NAVER', 'c', 'title', None, 'no-summary'),
            ('NAVER', 'd', 'title', text[:60], 'ambiguous'),
            ('NAVER', 'e', 'title', text[:60], 'ambiguous'),
            ('PUBLISHER', 'conflict', 'other title', text[:60], None),
        ]
        with self.db.cursor() as cur:
            cur.executemany(
                """INSERT INTO news.news_articles
                   (source,external_id,title,summary,content_url,publisher,url,published_at,
                    raw_data,content_status)
                   VALUES (%s,%s,%s,%s,%s,'일보','original',now(),'{}','unverified')""",
                rows,
            )
        for url in ('wrong-title', 'wrong-summary', 'no-summary', 'ambiguous', 'conflict'):
            with self.subTest(url=url):
                self.assertEqual(self.collect_history(url, text), 'unverified')
        self.assertEqual(
            self.db.execute("""SELECT count(*), count(content), count(content_fetched_at)
                FROM news.news_articles""").fetchone(),
            (len(rows), 0, 0),
        )
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.document_versions'), 0)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)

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

    def test_live_replay_keeps_history_publication_time(self):
        url = 'https://example.org/a'
        listed = self.now + timedelta(seconds=40)
        self.db.execute(
            """INSERT INTO news.publisher_queue(url,publisher,title,title_key,published_at)
               VALUES (%s,'일보','title','title',%s)""",
            (url, listed),
        )
        self.assertEqual(self.collect_history(url, 'original'), 'saved')
        versions = """SELECT document_version,processing_mode,input->>'content',
                             (input->>'published_at')::timestamptz
                      FROM pipeline.document_versions JOIN pipeline.outbox
                      USING (source,document_id,document_version) ORDER BY document_version"""
        first = (1, 'BACKFILL', 'original', self.now)
        with patch('news.direct.telemetry.record'):
            direct.store_article(self.db, '일보', url, 'title', listed, 'original', 'IT')
        self.assertEqual(self.one('SELECT status FROM news.publisher_queue'), 'saved')
        self.assertEqual(self.db.execute(versions).fetchall(), [first])

        direct.store_article(self.db, '일보', url, 'title', listed, 'revision', 'IT')
        self.assertEqual(
            self.db.execute(versions).fetchall(), [first, (2, 'REALTIME', 'revision', self.now)]
        )

    def test_publisher_external_id_keeps_publication_time(self):
        url = 'https://example.org/a'
        self.assertEqual(self.collect_history(url, 'original'), 'saved')
        # A legacy row without a content URL can still be found by its external ID.
        self.db.execute('UPDATE news.news_articles SET content_url=NULL')
        direct.store_article(
            self.db, '일보', url, 'title', self.now + timedelta(seconds=40), 'original', 'IT'
        )
        self.assertEqual(self.one('SELECT published_at FROM news.news_articles'), self.now)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 1)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.document_versions'), 1)

    def test_direct_first_fill(self):
        text = '가나다라마바사아자차카타파하' * 20
        self.db.execute(
            """INSERT INTO news.news_articles
            (source,external_id,title,publisher,url,published_at,raw_data,collection_mode,summary)
            VALUES ('NAVER','a','title','일보','a',%s,'{}',NULL,%s)""",
            (self.now, text[:60]),
        )
        self.live(text)
        self.assertIsNotNone(self.one('SELECT collected_at FROM pipeline.snapshots'))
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


class LiveIdentityTests(PipelineCase):
    publisher = '국민일보'
    url = 'https://example.org/story/1'
    title = '가상전자 반도체 연구개발 계획 발표'
    text = ('가상전자 반도체 연구개발 계획과 올해 신규 인력 채용에 관한 실습용 기사입니다. ' * 8).strip()

    def page(self, title, body):
        return (f'<meta property="og:title" content="{title}">'
                f'<meta property="article:section" content="경제">'
                f'<div id="articleBody">{body}</div>').encode()

    def process_live(self, listed_title, page):
        self.db.execute(
            """INSERT INTO news.publisher_queue(url,publisher,title,title_key,published_at)
               VALUES (%s,%s,%s,%s,%s)""",
            (self.url, self.publisher, listed_title, bodies.normalize(listed_title), self.now),
        )
        site = Mock(stopped=False, feed=None, refresh=False)
        site.get.return_value = page
        with patch('news.direct.telemetry.record'):
            result = direct.process_outlet(
                self.connect, self.publisher, drain=True, browser=False, live_site=site
            )
        self.assertEqual(result['saved'], 1)
        site.get.assert_called_once_with(self.url)
        return self.db.execute(
            "SELECT article_id,reused FROM news.publisher_queue WHERE status='saved'"
        ).fetchone()

    def save_history_page(self, listed_title, page):
        site = Mock()
        site.get.return_value = page
        history.article(
            self.db, site, self.publisher, 1, self.now, self.now + timedelta(days=1),
            (self.url, listed_title, self.now, None),
        )
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 1)

    def headlines(self):
        return self.db.execute("""SELECT document_version,input->>'title',processing_mode
            FROM pipeline.document_versions JOIN pipeline.outbox
            USING (source,document_id,document_version) ORDER BY document_version""").fetchall()

    def test_history_and_live_use_same_page_title_despite_different_listings(self):
        full = '[속보] ' + self.title
        page = self.page(full, self.text)
        self.save_history_page(self.title, page)
        self.assertEqual(self.process_live(full, page), (1, True))
        self.assertEqual(self.headlines(), [(1, full, 'BACKFILL')])

    def test_listing_only_prefix_does_not_change_the_stored_title(self):
        page = self.page(self.title, self.text)
        self.save_history_page(self.title, page)
        self.assertEqual(self.process_live('[속보] ' + self.title, page), (1, True))
        self.assertEqual(self.headlines(), [(1, self.title, 'BACKFILL')])

    def test_page_title_edit_alone_is_a_revision(self):
        self.save_history_page(self.title, self.page(self.title, self.text))
        corrected = '[정정] ' + self.title
        self.process_live(self.title, self.page(corrected, self.text))
        self.assertEqual(self.headlines(), [
            (1, self.title, 'BACKFILL'), (2, corrected, 'REALTIME'),
        ])

    def seed_naver(self, external_id='old', publisher=None):
        self.db.execute(
            """INSERT INTO news.news_articles
               (source,external_id,title,publisher,url,published_at,summary,raw_data,
                content_url,content_status,content,collection_mode)
               VALUES ('NAVER',%s,%s,%s,'https://example.org/old',%s,%s,'{}',%s,'saved',%s,NULL)""",
            (external_id, self.title, publisher or self.publisher, self.now - timedelta(days=365),
             self.text[:70], self.url, self.text),
        )

    def test_reused_url_does_not_replace_saved_naver_article(self):
        self.seed_naver()
        title = '모의자동차 신차 출시'
        body = ('모의자동차는 신형 전기차를 다음 달부터 출시하고 충전 시설도 늘릴 예정입니다. ' * 9).strip()
        article_id, reused = self.process_live(title, self.page(title, body))
        self.assertFalse(reused)
        # Both sources now have the same link. A replay must reuse the publisher row.
        direct.store_article(self.db, self.publisher, self.url, title, self.now, body, '경제')
        self.assertEqual(
            self.db.execute("""SELECT id,source,title,content FROM news.news_articles
                               ORDER BY id""").fetchall(),
            [(1, 'NAVER', self.title, self.text), (article_id, 'PUBLISHER', title, body)],
        )
        self.assertEqual(
            self.db.execute("""SELECT source,document_id,document_version,processing_mode
                               FROM pipeline.outbox ORDER BY source""").fetchall(),
            [('NAVER', '1', 1, 'REALTIME'), ('PUBLISHER', str(article_id), 1, 'REALTIME')],
        )

    def test_verified_naver_revision_keeps_id_and_original(self):
        self.seed_naver()
        revised = self.text + ' 추가 보도입니다.'
        self.assertEqual(self.process_live(self.title, self.page(self.title, revised)), (1, True))
        self.assertEqual(
            self.db.execute("""SELECT source,document_id,collection_mode,input->>'content'
                       FROM pipeline.document_versions ORDER BY document_version""").fetchall(),
            [('NAVER', '1', None, self.text), ('NAVER', '1', None, revised)],
        )

    def test_saved_naver_requires_one_matching_publisher_title_and_summary(self):
        for case in ('publisher', 'title', 'summary', 'ambiguous'):
            with self.subTest(case=case), self.db.transaction(force_rollback=True):
                self.seed_naver(publisher='다른일보' if case == 'publisher' else self.publisher)
                if case == 'ambiguous':
                    self.seed_naver('another')
                title = '다른 제목' if case == 'title' else self.title
                text = '대체 에너지 투자 확대' * 25 if case == 'summary' else self.text + ' 수정'
                direct.store_article(self.db, self.publisher, self.url, title, self.now, text, '경제')
                self.assertEqual(
                    self.one("SELECT count(*) FROM news.news_articles WHERE source='PUBLISHER'"), 1
                )
                self.assertEqual(
                    self.one("SELECT max(document_version) FROM pipeline.outbox WHERE source='NAVER'"),
                    1,
                )
