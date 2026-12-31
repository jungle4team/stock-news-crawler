import io
import os
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import MagicMock, patch

from disclosure.documents import download, StopDownload


def archive(name):
    data = io.BytesIO()
    with zipfile.ZipFile(data, 'w') as z:
        z.writestr(name + '.xml', '<html>test</html>')
    return data.getvalue()


@patch('disclosure.documents.time.sleep')
class DocumentsTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.enterContext(patch.dict(os.environ, DART_ARCHIVE_STORAGE='local'))
        self.enterContext(patch('disclosure.documents.ROOT', Path(temp.name)))
        self.path = Path(temp.name) / 'data/dart/2026-12-29/20261229000123.zip'
        self.path.parent.mkdir(parents=True)
        self.session = MagicMock()
        self.response = self.session.get.return_value.__enter__.return_value
        self.response.status_code = 200

    def fetch(self):
        return download(self.session, 'test', '20261229000123', self.path)

    def test_reuse_after_interruption(self, sleep):
        self.response.content = archive('20261229000123')
        data, error, acquired = self.fetch()
        self.assertEqual((data, error), (self.response.content, None))
        self.assertIsNotNone(acquired.tzinfo)
        self.assertFalse(self.path.exists())  # Only save() may allocate a path.
        self.path.write_bytes(data)  # Simulate interruption after installation.
        self.assertEqual(self.fetch(), (self.response.content, None, None))
        self.session.get.assert_called_once()

    def test_wrong_id_or_truncated(self, sleep):
        for data in (archive('456'), archive('20261229000123')[:-10]):
            self.response.content = data
            self.assertEqual(self.fetch(), (None, 'bad_zip', None))
            self.assertFalse(self.path.exists())

    def test_missing(self, sleep):
        self.response.content = b'<result><status>014</status></result>'
        self.assertEqual(self.fetch(), (None, '014', None))
        self.assertFalse(self.path.exists())

    def test_quota_stops_immediately(self, sleep):
        self.response.content = b'<result><status>020</status></result>'
        with self.assertRaisesRegex(StopDownload, '020'):
            self.fetch()
        self.session.get.assert_called_once()
        self.assertFalse(self.path.exists())
