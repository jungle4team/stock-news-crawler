import hashlib
import io
import zipfile

from disclosure import documents
from pipeline.archive import verify
from tests.dart_case import DartCase


def revision(number, text):
    data = io.BytesIO()
    with zipfile.ZipFile(data, 'w') as z:
        z.writestr(number + '.xml', text)
    return data.getvalue()


class ArchiveHistoryTests(DartCase):
    def test_missing_original_never_receives_new_bytes(self):
        doc, path, original = self.filing()
        changed = revision(doc, '<v2/>')
        digest = hashlib.sha256(changed).hexdigest()
        for data in (original, changed):
            documents.save(self.db, doc, path, data, None)
        path.rename(path.with_suffix('.backup'))
        before = self.db.execute('SELECT * FROM pipeline.outbox ORDER BY document_version').fetchall()
        for _ in range(10):
            documents.recover(self.db, doc, digest, 'REALTIME')
        documents.save(self.db, doc, path, changed, None)
        self.assertFalse(path.exists())
        self.assertEqual(before, self.db.execute(
            'SELECT * FROM pipeline.outbox ORDER BY document_version').fetchall())
        documents.save(self.db, doc, path, revision(doc, '<v3/>'), None)
        self.assertFalse(path.exists())
        path.with_suffix('.backup').rename(path)
        documents.recover(self.db, doc, hashlib.sha256(original).hexdigest(), 'BACKFILL')
        versions = self.db.execute('SELECT input FROM pipeline.snapshots ORDER BY document_version').fetchall()
        self.assertEqual(len(versions), 3)
        for body, in versions:
            verify(self.root, doc, body)
        self.assertEqual(self.one('SELECT sha256 FROM disclosure.documents'), versions[-1][0]['archive']['sha256'])

    def test_quarantined_default_does_not_change_hashed_path(self):
        doc, path, data = self.filing()
        digest = hashlib.sha256(data).hexdigest()
        path.parent.mkdir(parents=True)
        path.write_bytes(b'broken')
        with self.db.transaction(force_rollback=True):
            documents.save(self.db, doc, path, data, None)
        path.rename(path.with_suffix('.broken'))
        documents.recover(self.db, doc, digest, 'BACKFILL')
        documents.recover(self.db, doc, digest, 'BACKFILL')
        documents.save(self.db, doc, path, data, None)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 1)
        self.assertIsNone(self.one('SELECT collected_at FROM pipeline.snapshots'))
        self.assertFalse(path.exists())
        self.assertEqual(self.root / self.one('SELECT file_path FROM disclosure.documents'),
                         path.with_suffix(f'.{digest}.zip'))

    def test_committed_corruption_is_not_hidden_by_another_filename(self):
        doc, path, data = self.filing()
        documents.save(self.db, doc, path, data, None)
        path.write_bytes(b'corrupt')
        with self.assertRaises(FileExistsError):
            documents.save(self.db, doc, path, data, None)
        self.assertEqual(path.read_bytes(), b'corrupt')
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 1)
