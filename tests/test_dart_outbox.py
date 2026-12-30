import hashlib
import io
import os
import stat
import zipfile
from datetime import timedelta
from unittest.mock import Mock, patch

from disclosure import daily, documents
from tests.dart_case import DartCase


class DartOutboxTests(DartCase):
    def test_archive_contract(self):
        documents.save(self.db, *self.filing(), None)
        self.assert_sample('dart_original')

    def test_archive_permissions_follow_umask(self):
        for sample, mask, expected in (
            ('dart_original', 0o022, 0o644),
            ('dart_correction', 0o077, 0o600),
        ):
            with self.subTest(umask=oct(mask)):
                doc, path, data = self.filing(sample)
                changed = io.BytesIO()
                with zipfile.ZipFile(changed, 'w') as z:
                    z.writestr(doc + '.xml', '<changed/>')
                updated = changed.getvalue()
                hashed = path.with_suffix(f'.{hashlib.sha256(updated).hexdigest()}.zip')
                for content, saved in ((data, path), (updated, hashed)):
                    previous = os.umask(mask)
                    try:
                        documents.save(self.db, doc, path, content, None)
                        self.assertEqual(stat.S_IMODE(saved.stat().st_mode), expected)
                        os.umask(0o027)
                        documents.save(self.db, doc, path, content, None)
                        self.assertEqual(stat.S_IMODE(saved.stat().st_mode), expected)
                    finally:
                        os.umask(previous)

    def test_interruption_corruption_and_changed_archive(self):
        doc, path, data = self.filing()
        for code in ['014', 'network']:
            documents.save(self.db, doc, path, None, code)
        with self.assertRaises(zipfile.BadZipFile):
            documents.save(self.db, doc, path, data[:-12], None)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.snapshots'), 0)
        with self.db.transaction(force_rollback=True):
            documents.save(self.db, doc, path, data, None)
        self.assertTrue(path.exists())
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)
        session = Mock()
        recovered, error, acquired = documents.download(session, 'test', doc, path)
        session.get.assert_not_called()
        documents.save(self.db, doc, path, recovered, error, acquired)
        self.assertIsNone(self.one('SELECT collected_at FROM pipeline.snapshots'))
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
        self.assertEqual(self.one('SELECT count(collected_at) FROM pipeline.snapshots'), 0)

    def run_batch(self, end, *, daily_run=True, limit=10):
        kwargs = {}
        if daily_run:
            kwargs = dict(
                start=daily.START, prioritize_from=daily.END
            )
        with (
            self.connect() as db,
            patch.object(documents.shutil, 'disk_usage', return_value=Mock(free=20 * 1024**3)),
        ):
            # Only local archives or a patched download. Never make an HTTP request.
            documents.run(db, None, end, limit, 'test', **kwargs)

    def reserve_today(self, doc):
        # Simulate the prior committed discovery, even when no ZIP can be fetched.
        self.db.execute("""UPDATE disclosure.filings SET archive_request_mode='REALTIME'
            WHERE filing_id=%s AND archive_request_mode IS NULL""", (doc,))

    def test_daily_realtime_and_older_backfill(self):
        # Both receipts meet the priority cutoff. Only yesterday's is new.
        old = self.filing()
        new = self.filing('dart_correction')
        self.reserve_today(new[0])
        for _, path, data in (old, new):
            path.parent.mkdir(parents=True)
            path.write_bytes(data)
        end = self.now.date()
        self.run_batch(end)
        self.assert_sample('dart_original')
        row = self.db.execute(
            """SELECT d.collection_mode, v.collection_mode, v.input, o.processing_mode, o.payload
               FROM disclosure.documents d JOIN pipeline.document_versions v
                 ON d.source=v.source AND d.filing_id=v.document_id
               JOIN pipeline.outbox o ON (o.source,o.document_id,o.document_version)
                                       =(v.source,v.document_id,v.document_version)
               WHERE d.filing_id=%s""",
            (new[0],),
        ).fetchone()
        history, version_mode, body, route, event = row
        self.assertEqual((history, version_mode, route), ('REALTIME',) * 3)
        self.assertEqual(body, self.samples['dart_correction']['request']['input'])
        self.validator.validate(event)
        self.assertEqual((event['collection_mode'], event['processing_mode']), ('REALTIME',) * 2)
        self.run_batch(end + timedelta(days=1))
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 2)

    def test_deferred_and_retried_daily_archive_keeps_mode(self):
        doc, path, data = self.filing('dart_correction')
        end = self.now.date()
        self.reserve_today(doc)
        self.run_batch(end, limit=0)
        self.assertEqual(self.one('SELECT count(*) FROM disclosure.documents'), 0)
        with patch.object(documents, 'download', return_value=(None, 'network', None)):
            self.run_batch(end + timedelta(days=1))
        self.assertEqual(self.one('SELECT status FROM disclosure.documents'), 'retry')
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)
        path.parent.mkdir(parents=True)
        path.write_bytes(data)
        self.run_batch(end + timedelta(days=2))
        self.assertEqual(
            self.db.execute(
                'SELECT document_id,collection_mode,processing_mode FROM pipeline.outbox'
            ).fetchall(),
            [(doc, 'REALTIME', 'REALTIME')],
        )

    def test_daily_file_recovery_after_rollback(self):
        doc, path, data = self.filing('dart_correction')
        self.reserve_today(doc)
        end = self.now.date()
        with (
            patch.object(documents, 'download', return_value=(data, None, self.now)),
            patch.object(documents, 'capture', side_effect=RuntimeError('interrupted')),
        ):
            with self.assertRaisesRegex(RuntimeError, 'interrupted'):
                self.run_batch(end)
        self.assertTrue(path.exists())
        self.assertEqual(self.one('SELECT count(*) FROM disclosure.documents'), 0)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)
        self.run_batch(end + timedelta(days=1))
        self.assertEqual(self.one('SELECT processing_mode FROM pipeline.outbox'), 'REALTIME')

    def test_manual_retry_is_not_promoted_by_daily_run(self):
        _, path, data = self.filing()
        end = daily.END + timedelta(days=1)
        with patch.object(documents, 'download', return_value=(None, 'network', None)):
            self.run_batch(end, daily_run=False)
        path.parent.mkdir(parents=True)
        path.write_bytes(data)
        self.run_batch(end)
        self.assert_sample('dart_original')

    def test_recover_honors_pending_daily_request(self):
        doc, path, data = self.filing('dart_correction')
        self.reserve_today(doc)
        self.run_batch(self.now.date(), limit=0)
        path.parent.mkdir(parents=True)
        path.write_bytes(data)
        documents.recover(self.db, doc, hashlib.sha256(data).hexdigest(), 'BACKFILL')
        self.assertEqual(self.one('SELECT processing_mode FROM pipeline.outbox'), 'REALTIME')
        self.assertEqual(self.one('SELECT collection_mode FROM disclosure.documents'), 'REALTIME')

    def test_manual_interruption_before_commit_keeps_first_route(self):
        doc, path, data = self.filing('dart_correction')
        end = self.now.date()
        self.run_batch(end, daily_run=False, limit=0)
        self.assertIsNone(self.one('SELECT archive_request_mode FROM disclosure.filings'))

        def response(*args):
            # Observe the committed choice from an independent connection, before I/O.
            self.assertEqual(self.one('SELECT archive_request_mode FROM disclosure.filings'), 'BACKFILL')
            return data, None, self.now

        with (
            patch.object(documents, 'download', side_effect=response),
            patch.object(documents, 'capture', side_effect=RuntimeError('interrupted')),
            self.assertRaisesRegex(RuntimeError, 'interrupted'),
        ):
            self.run_batch(end, daily_run=False)
        self.assertTrue(path.is_file())
        self.assertEqual(self.one('SELECT count(*) FROM disclosure.documents'), 0)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)
        self.run_batch(end)
        self.run_batch(end)
        self.assertEqual(self.db.execute(
            'SELECT document_id,collection_mode,processing_mode FROM pipeline.outbox'
        ).fetchall(), [(doc, 'BACKFILL', 'BACKFILL')])
        self.assertIsNone(self.one('SELECT collected_at FROM pipeline.snapshots'))

    def test_concurrent_reservation_keeps_prior_mode(self):
        from concurrent.futures import ThreadPoolExecutor

        doc, _, _ = self.filing()
        with self.connect() as other, ThreadPoolExecutor(max_workers=1) as pool:
            with self.db.transaction():
                self.db.execute("UPDATE disclosure.filings SET archive_request_mode='REALTIME'")
                pending = pool.submit(documents.reserve_backfill, other, doc)
            pending.result(timeout=5)
        self.assertEqual(self.one('SELECT archive_request_mode FROM disclosure.filings'), 'REALTIME')
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)
