import hashlib
import io
import zipfile
from unittest.mock import Mock

from disclosure import documents
from tests.dart_case import DartCase


class DartOutboxTests(DartCase):
    def test_archive_contract(self):
        documents.save(self.db, *self.filing(), None)
        self.assert_sample('dart_original')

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
