import csv
import io
import os
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from news import body_audit, direct
from tests.pipeline_case import PipelineCase

TITLE = '가상 기업 발표'
BODY = '다음 분기에 합성 제품의 생산 규모와 수출 물량을 늘린다고 발표했다. ' * 10
PAGE = f'<title>{TITLE}</title><div id="magazineView">260만원<br>{BODY}</div>'.encode()


class AuditTests(unittest.TestCase):
    def setUp(self):
        self.folder = Path(self.enterContext(TemporaryDirectory()))
        self.row = {
            'source': 'NAVER', 'document_id': '12', 'document_version': None,
            'publisher': '한경비즈니스', 'title': TITLE, 'summary': BODY[:60],
            'content': BODY, 'repeated': False,
        }

    def test_no_implicit_database_or_unbounded_range(self):
        with (
            patch.dict(os.environ, NEWS_DATABASE_URL=''),
            patch('psycopg.connect') as connect,
            redirect_stderr(io.StringIO()),
        ):
            for args in ([], ['--first-id', '4', '--last-id', '2'], ['--first-id', '1', '--last-id', '2']):
                with self.assertRaises(SystemExit) as error:
                    body_audit.main(args)
                self.assertEqual(error.exception.code, 2)
            connect.assert_not_called()

    def test_no_html_requires_evidence_for_recollection(self):
        self.assertEqual(body_audit.classify(self.row, None), ('UNVERIFIED', 'no_html'))
        self.row['summary'] = '다른 기업의 거래 내역' * 8
        self.assertEqual(body_audit.classify(self.row, self.folder), ('RECOLLECT', 'preview_check_failed'))
        self.row['repeated'] = True
        self.assertEqual(body_audit.classify(self.row, self.folder), ('RECOLLECT', 'repeated_ending'))

    def test_archived_html_must_pass_article_checks(self):
        path = self.folder / 'NAVER-12-legacy.html'
        for page in (b'', b'<title>other</title>', PAGE + b'"isAccessibleForFree":false',
                     PAGE.replace(BODY.encode(), b'short')):
            path.write_bytes(page)
            self.assertEqual(body_audit.classify(self.row, self.folder)[0], 'REVIEW')
        path.write_bytes(PAGE)
        self.row['summary'] = '무관한 요약' * 10
        self.assertEqual(body_audit.classify(self.row, self.folder), ('REVIEW', 'body_or_preview'))
        self.row['summary'] = BODY[:60]
        for value, action in [('260만원  ', 'UNCHANGED'), ('-260만원 ', 'REEXTRACT'), ('26.0만원 ', 'REEXTRACT')]:
            self.row['content'] = value + BODY
            self.assertEqual(body_audit.classify(self.row, self.folder)[0], action)


class SavedArticleAuditTests(PipelineCase):
    def test_same_original_url_across_sources_is_not_a_repeated_rail(self):
        direct.store_article(self.db, 'KBS', 'same', TITLE, self.now, BODY, 'IT')
        self.db.execute("""INSERT INTO news.news_articles
            (source,external_id,title,publisher,url,published_at,raw_data,content_url,content)
            VALUES ('NAVER','copy','other','KBS','listing',now(),'{}','same',%s)""", (BODY,))
        rows = self.db.execute(body_audit.ARTICLES, (1, 2, body_audit.PUBLISHERS)).fetchall()
        self.assertEqual([row[-1] for row in rows], [False, False])

    def test_audit_is_bounded_read_only_and_reports_only_keys_and_findings(self):
        repeated = '다른 종목의 인기 기사 12:34 ' * 15
        for url, publisher, content in [
            ('a', '한경비즈니스', BODY), ('b', '디지털데일리', '첫 번째 ' + repeated),
            ('c', '디지털데일리', '두 번째 ' + repeated), ('d', '부산일보', BODY),
            ('e', 'KBS', '별도 방송 ' + repeated), ('f', 'KBS', '구간 밖 ' + repeated),
        ]:
            direct.store_article(self.db, publisher, url, TITLE, self.now, content, 'IT')
        direct.store_article(self.db, '한경비즈니스', 'a', TITLE, self.now, '일부 ' + BODY, 'IT')
        (self.root / 'PUBLISHER-1-2.html').write_bytes(PAGE)
        output = io.StringIO()
        with (
            patch.dict(os.environ, NEWS_DATABASE_URL=self.dsn),
            patch('requests.Session.get', side_effect=AssertionError('unexpected HTTP')),
            redirect_stdout(output),
        ):
            body_audit.main(['--first-id', '1', '--last-id', '5', '--html-dir', str(self.root)])
        rows = list(csv.DictReader(io.StringIO(output.getvalue())))
        self.assertEqual([(r['document_id'], r['document_version'], r['action']) for r in rows], [
            ('1', '2', 'REEXTRACT'), ('2', '1', 'RECOLLECT'), ('3', '1', 'RECOLLECT'),
            ('5', '1', 'UNVERIFIED'),
        ])
        self.assertNotIn(TITLE, output.getvalue())
        self.assertNotIn('12:34', output.getvalue())
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.snapshots'), 7)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 7)
        self.assertEqual(self.one('SELECT content FROM news.news_articles WHERE id=1'), '일부 ' + BODY)
