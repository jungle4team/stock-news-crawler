"""Time provenance on synthetic inputs only. Run with TEST_PIPELINE=1 for DB cases."""

import io
import unittest
import zipfile
from datetime import datetime, timedelta
from unittest.mock import MagicMock, Mock, patch

from disclosure import documents
from news import direct, history
from news.classification.sections import published_time
from news.publication import precision
from pipeline.backfill import reconcile
from tests.dart_case import DartCase
from tests.pipeline_case import ROOT


class PublicationTests(unittest.TestCase):
    def test_resolution_uses_source_text(self):
        self.assertEqual(precision("2026-01-01T09:00:00+09:00"), "SECOND")
        self.assertEqual(precision("2026-01-01T09:00+09:00"), "MINUTE")
        self.assertEqual(precision("2026-01-01"), "DAY")
        self.assertIsNone(precision("unknown"))
        data = b'<script type="application/ld+json">{"datePublished":"2026-01-01"}</script>'
        self.assertEqual(history.metadata(data, "title", None)[2:], ("JSON_LD", "DAY"))

    def test_listing_seconds_and_relative_time_fallback(self):
        site = Mock(origin="https://example.org")
        now = datetime.fromisoformat("2026-01-01T10:00:00+09:00")

        def listing_time(label):
            data = f'<div><p class="listTitle"><a href="/a">T</a></p><div class="listSubtitle">{label}</div></div>'
            times = {}
            _, stamp, url = next(
                direct.section_rows(site, "데일리안", data.encode(), now, times=times)
            )
            return stamp, *times[url, stamp]

        actual, origin, resolution = listing_time("2026-01-01 09:00:37")
        self.assertEqual((actual.second, origin, resolution), (37, "LISTING", "SECOND"))
        fallback = listing_time("3분 전")
        self.assertEqual(fallback, (now, "RELATIVE", "ESTIMATED"))
        self.assertEqual(published_time(b"<html/>", *fallback), fallback)
        meta = (
            b'<meta property="article:published_time" content="2026-01-01T09:57+09:00">'
        )
        self.assertEqual(
            published_time(meta, *fallback),
            (now - timedelta(minutes=3), "ARTICLE_META", "MINUTE"),
        )


class VersionTimeTests(DartCase):
    def test_archive_candidates_accepts_previous_view_definition(self):
        # The previous downloader executes this definition on every run.
        self.db.execute("""CREATE OR REPLACE VIEW disclosure.archive_candidates AS
            SELECT d.filing_id, d.collection_mode, jsonb_build_object(
                'report_name',f.report_name,'corp_name',f.corp_name,'corp_code',f.corp_code,
                'stock_code',f.stock_code,'receipt_date',to_char(f.receipt_date,'YYYY-MM-DD'),
                'published_at',pipeline.utc(f.published_at),
                'archive',jsonb_build_object(
                    'relative_path',substr(d.file_path,length('data/dart/')+1),
                    'size_bytes',d.size_bytes,'sha256',d.sha256)) AS input
            FROM disclosure.documents d JOIN disclosure.filings f USING(source,filing_id)
            WHERE d.source='DART' AND d.status='saved'
              AND d.file_path LIKE 'data/dart/%'""")
        self.assertEqual(
            [field.name for field in self.db.execute(
                'SELECT * FROM disclosure.archive_candidates LIMIT 0').description],
            ['filing_id', 'collection_mode', 'input'],
        )

    def timing(self):
        return self.db.execute("""SELECT collected_at,snapshot_created_at,
            published_at_source,published_at_precision FROM pipeline.snapshots
            ORDER BY document_version""").fetchall()

    def test_version_evidence_survives_retry_and_cutoff(self):
        def write(minutes, body, resolution):
            with patch("news.direct.datetime") as clock:
                clock.now.return_value = self.now + timedelta(minutes=minutes)
                direct.store_article(
                    self.db,
                    "paper",
                    "https://example.org/1",
                    "title",
                    self.now,
                    body,
                    "IT",
                    "RSS",
                    resolution,
                )

        write(1, "v1", "MINUTE")
        original = self.timing()
        write(2, "v1", "SECOND")
        self.assertEqual(self.timing(), original)
        self.assertEqual(self.one("SELECT count(*) FROM pipeline.outbox"), 1)
        with self.db.transaction(force_rollback=True):
            write(3, "rollback", "SECOND")
        self.assertEqual(self.timing(), original)
        write(123, "v2", "SECOND")
        first, second = self.timing()
        self.assertEqual(first, original[0])
        self.assertEqual(first[0], self.now + timedelta(minutes=1))
        self.assertEqual(second[0], self.now + timedelta(minutes=123))
        self.assertEqual(first[2:], ("RSS", "MINUTE"))
        self.assertEqual(second[2:], ("RSS", "SECOND"))
        self.assertIsNotNone(first[1].tzinfo)
        self.assertEqual(self.one("SELECT count(*) FROM pipeline.outbox"), 2)
        before = self.db.execute(
            """SELECT input->>'content' FROM pipeline.snapshots
            WHERE source='PUBLISHER' AND document_id='1' AND collected_at<=%s
            ORDER BY collected_at DESC, document_version DESC LIMIT 1""",
            (self.now + timedelta(hours=1),),
        ).fetchone()
        self.assertEqual(before, ("v1",))
        self.db.execute("UPDATE news.news_articles SET title='edited without fetching'")
        self.assertIsNone(self.timing()[-1][0])

    def test_different_listing_stamp_cannot_replace_page_evidence(self):
        args = self.db, "paper", "https://example.org/item", "title"
        direct.store_article(*args, self.now, "v1", "IT", "JSON_LD", "SECOND")
        listed = self.now + timedelta(minutes=1)
        direct.store_article(*args, listed, "v2", "IT", "RSS", "MINUTE")
        self.assertEqual([row[2:] for row in self.timing()], [("JSON_LD", "SECOND")] * 2)
        self.assertEqual(
            self.one("SELECT count(DISTINCT input->>'published_at') FROM pipeline.snapshots"), 1
        )

    def test_relative_fallback_is_not_an_exact_publication_time(self):
        direct.store_article(
            self.db,
            "데일리안",
            "https://example.org/relative",
            "title",
            self.now,
            "body",
            "IT",
            "RELATIVE",
            "ESTIMATED",
        )
        self.assertEqual(self.timing()[0][2:], ("RELATIVE", "ESTIMATED"))
        self.assertEqual(
            self.one("SELECT input->>'published_at' FROM pipeline.snapshots"),
            "2026-12-30T00:00:00Z",
        )
        self.assertEqual(self.one("SELECT count(*) FROM pipeline.outbox"), 1)

    def test_realtime_queue_keeps_rss_precision(self):
        site = Mock(origin="https://example.org", stopped=False)
        site.get.return_value = b"""<rss><channel><item><title>Market</title>
            <pubDate>Wed, 30 Dec 2026 09:00:00 +0900</pubDate>
            <link>https://example.org/live</link></item></channel></rss>"""
        with patch.dict(direct.FEEDS, {"paper": ("example.org", "/feed")}):
            self.assertEqual(direct.enqueue(self.db, site, "paper", self.now), 1)
            site.get.return_value = b"<html/>"
            with (
                patch("news.direct.Publisher", return_value=site),
                patch("news.direct.article_section", return_value="IT"),
                patch("news.direct.read_page", return_value=("Market", "body")),
            ):
                direct.process_outlet(self.connect, "paper", drain=True)
        self.assertEqual(self.timing()[0][2:], ("RSS", "SECOND"))
        self.assertEqual(
            self.timing()[0][0],
            self.one("SELECT content_fetched_at FROM news.news_articles"),
        )

    def test_history_queue_keeps_sitemap_precision(self):
        site = Mock(origin="https://example.org")
        site.get.return_value = b"""<urlset><url><loc>https://example.org/past</loc>
            <title>Market</title><publication_date>2026-12-30T09:00+09:00</publication_date>
            </url></urlset>"""
        end = self.now + timedelta(days=1)
        self.db.execute(
            "INSERT INTO news.history_runs(starts_at,ends_at) VALUES (%s,%s)",
            (self.now, end),
        )
        history.scan(
            self.db,
            site,
            "paper",
            1,
            self.now,
            end,
            (1, "feed", "/feed", self.now.date(), 1, None),
        )
        row = self.db.execute("""SELECT url,title,stamp,hint,published_at_source,published_at_precision
                               FROM news.history_queue""").fetchone()
        site.get.return_value = b"<html/>"
        with (
            patch("news.history.article_section", return_value="IT"),
            patch("news.history.read_page", return_value=("Market", "body")),
        ):
            history.article(self.db, site, "paper", 1, self.now, end, row)
        self.assertEqual(self.timing()[0][2:], ("SITEMAP", "MINUTE"))
        self.assertIsNotNone(self.timing()[0][0])
        self.assertEqual(
            self.one("SELECT processing_mode FROM pipeline.outbox"), "BACKFILL"
        )

    def test_legacy_import_and_pre_revision_capture_do_not_guess(self):
        self.db.execute("ALTER TABLE news.news_articles DISABLE TRIGGER article_saved")
        self.live("legacy")
        self.insert_news("news_initial")
        self.db.execute("ALTER TABLE news.news_articles ENABLE TRIGGER article_saved")
        self.live("new")
        self.assertIsNone(self.timing()[0][0])
        self.assertIsNotNone(self.timing()[1][0])
        with self.connect() as reader:
            self.assertEqual(reconcile(reader, self.db, [], self.root), (2, 0))
        self.assertEqual(
            self.one(
                "SELECT count(*) FROM pipeline.snapshots WHERE collected_at IS NULL"
            ),
            2,
        )
        self.assertEqual(
            self.one("SELECT count(snapshot_created_at) FROM pipeline.snapshots"), 3
        )
        self.assert_sample("news_initial")

    def test_dart_date_only_and_retry(self):
        doc, path, data = self.filing()
        session = MagicMock()
        response = session.get.return_value.__enter__.return_value
        response.status_code, response.content = 200, data
        with patch("disclosure.documents.time.sleep"):
            result = documents.download(session, "test", doc, path)
        documents.save(self.db, doc, path, *result)
        original = self.timing()
        self.assertIsNotNone(result[2])
        self.assertEqual(original[0][0], result[2])
        self.assertEqual(original[0][2:], (None, None))
        self.assert_sample("dart_original")
        documents.save(self.db, doc, path, data, None, result[2] + timedelta(days=1))
        self.assertEqual(self.timing(), original)
        self.assertEqual(self.one("SELECT count(*) FROM pipeline.outbox"), 1)

    def test_dart_new_bytes_preserve_two_distinct_observations(self):
        doc, path, data = self.filing()
        self.db.execute(
            """UPDATE disclosure.filings SET published_at=%s,
            published_at_source='TEST_SOURCE', published_at_precision='MINUTE'""",
            (self.now,),
        )
        documents.save(self.db, doc, path, data, None, self.now)
        changed = io.BytesIO()
        with zipfile.ZipFile(changed, "w") as archive:
            archive.writestr(doc + ".xml", "<changed/>")
        later = self.now + timedelta(hours=3)
        documents.save(self.db, doc, path, changed.getvalue(), None, later)
        self.assertEqual([t[0] for t in self.timing()], [self.now, later])
        self.assertEqual(self.timing()[1][2:], ("TEST_SOURCE", "MINUTE"))
        self.assertEqual(self.one("SELECT count(*) FROM pipeline.outbox"), 2)

    def test_dart_initial_backfill_keeps_publication_evidence(self):
        doc, path, data = self.filing()
        self.db.execute("""UPDATE disclosure.filings SET published_at=%s,
            published_at_source='TEST_SOURCE', published_at_precision='MINUTE'""",
            (self.now,))
        with patch.object(documents, 'capture'):
            documents.save(self.db, doc, path, data, None, self.now)
        with self.connect() as reader:
            self.assertEqual(reconcile(reader, self.db, [], self.root), (1, 0))
        self.assertEqual(self.timing()[0][2:], ('TEST_SOURCE', 'MINUTE'))

    def test_schema_upgrade_keeps_existing_times_unknown_and_v1_unchanged(self):
        self.live()
        # Simulate the previous six-column table on the disposable test cluster.
        self.db.execute("""ALTER TABLE pipeline.snapshots DROP COLUMN collected_at,
            DROP COLUMN snapshot_created_at, DROP COLUMN published_at_source,
            DROP COLUMN published_at_precision""")
        for _ in range(2):
            for file in (
                "schema.sql",
                "history.sql",
                "disclosure/schema.sql",
                "disclosure/documents.sql",
            ):
                self.db.execute((ROOT / file).read_text())
        self.assertEqual(self.timing(), [(None, None, None, None)])
        self.live("new")
        self.assertIsNotNone(self.timing()[1][1])
        fields = self.db.execute(
            "SELECT * FROM pipeline.document_versions LIMIT 0"
        ).description
        self.assertEqual(
            [field.name for field in fields],
            [
                "source",
                "document_id",
                "document_version",
                "document_type",
                "collection_mode",
                "input",
            ],
        )
