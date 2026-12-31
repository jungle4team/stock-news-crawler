"""No AWS profile, metadata endpoint, credentials, or bucket is used."""
import base64
import hashlib
import io
import os
import traceback
import unittest
from unittest.mock import MagicMock, Mock, patch

from disclosure import documents
from pipeline.archive_copy import compare
from pipeline.backfill import reconcile
from pipeline.storage import LocalArchives, S3Archives, StorageUnavailable, storage_for
from tests.dart_case import DartCase
from tests.test_archive_history import revision


class ArchiveFailureTests(unittest.TestCase):
    def test_configuration_checked_before_first_candidate(self):
        for mode, setting in [('S3', 'DART_ARCHIVE_STORAGE'), ('s3', 'DART_S3_PREFIX')]:
            with (
                self.subTest(mode=mode),
                patch.dict(os.environ, DART_ARCHIVE_STORAGE=mode, DART_S3_BUCKET='test-bucket',
                           DART_S3_PREFIX='/crawler/dart'),
                patch('pipeline.storage.s3_store', side_effect=lambda b, p: S3Archives(Mock(), b, p)),
                patch('pipeline.backfill._candidate_cursor') as cursor,
            ):
                with self.assertRaisesRegex(ValueError, setting):
                    reconcile(Mock(), Mock(), ())
                cursor.assert_not_called()

    def test_copy_failure_identifies_truncated_source_and_stops(self):
        number = '20261228000001'
        key = f'2026-12-28/{number}.zip'
        body = {'receipt_date': '2026-12-28', 'archive': {
            'relative_path': key, 'sha256': 'a' * 64, 'size_bytes': 4}}
        db = MagicMock()
        rows = db.cursor.return_value.__enter__.return_value
        rows.__iter__.return_value = [(number, body)] * 2
        source, destination = Mock(), Mock()
        source.read.return_value = b'abc'
        with self.assertRaisesRegex(ValueError, 'archive mismatch') as caught:
            compare(db, source, destination, copy=True)
        output = ''.join(traceback.format_exception_only(caught.exception))
        self.assertIn(number, output)
        self.assertIn(key, output)
        source.read.assert_called_once_with(key)
        destination.put.assert_not_called()


def error(status, code):
    from botocore.exceptions import ClientError

    return ClientError({'Error': {'Code': code}, 'ResponseMetadata': {'HTTPStatusCode': status}}, 'test')


class MemoryClient:
    def __init__(self):
        self.objects = {}

    def get_object(self, *, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise error(404, 'NoSuchKey')
        data = self.objects[Bucket, Key]
        return {'Body': io.BytesIO(data), 'ContentLength': len(data)}

    def put_object(self, *, Bucket, Key, Body, IfNoneMatch, ChecksumSHA256, ContentType):
        if (IfNoneMatch != '*' or ContentType != 'application/zip' or
                ChecksumSHA256 != base64.b64encode(hashlib.sha256(Body).digest()).decode()):
            raise AssertionError('expected conditional put with content checksum')
        if (Bucket, Key) in self.objects:
            raise error(412, 'PreconditionFailed')
        self.objects[Bucket, Key] = Body


@unittest.skipUnless(os.getenv('TEST_S3') == '1', 'requires optional boto3 SDK')
class S3Tests(DartCase):
    def setUp(self):
        super().setUp()
        self.client = MemoryClient()
        self.store = S3Archives(self.client, 'test-bucket', 'tenant/dart/')
        self.enterContext(patch.dict(os.environ, DART_ARCHIVE_STORAGE='s3',
                                     DART_S3_BUCKET='test-bucket', DART_S3_PREFIX='tenant/dart'))
        self.factory = self.enterContext(patch('pipeline.storage.s3_store', return_value=self.store))

    def test_upload_rollback_recovery_and_revisions(self):
        doc, path, data = self.filing()
        with self.db.transaction(force_rollback=True):
            documents.save(self.db, doc, path, data, None)
        self.assertFalse(path.exists())
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)
        self.assertEqual(len(self.client.objects), 1)
        self.assertEqual(documents.download(Mock(), 'test', doc, path), (data, None, None))
        for _ in range(2):
            documents.recover(self.db, doc, hashlib.sha256(data).hexdigest(), 'BACKFILL')
        self.assert_sample('dart_original')
        self.assertIsNone(self.one('SELECT collected_at FROM pipeline.snapshots'))
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 1)
        changed = revision(doc, '<updated/>')
        documents.save(self.db, doc, path, changed, None)
        documents.save(self.db, doc, path, changed, None)
        self.assertEqual(len(self.client.objects), 2)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.snapshots'), 2)
        self.assertEqual(self.client.objects['test-bucket', 'tenant/dart/2026-12-28/' + doc + '.zip'], data)
        self.factory.assert_called_with('test-bucket', 'tenant/dart')

    def test_upload_failure_and_bad_readback_leave_no_database_state(self):
        doc, path, data = self.filing()
        with patch.object(self.client, 'put_object', side_effect=error(409, 'ConditionalRequestConflict')):
            with self.assertRaises(StorageUnavailable):
                documents.save(self.db, doc, path, data, None)
        with patch.object(self.client, 'get_object', side_effect=[
            error(404, 'NoSuchKey'), {'Body': io.BytesIO(b'bad'), 'ContentLength': 3}
        ]):
            with self.assertRaisesRegex(ValueError, 'mismatch'):
                documents.save(self.db, doc, path, data, None)
        self.assertEqual(self.one('SELECT count(*) FROM disclosure.documents'), 0)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.snapshots'), 0)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 0)
        documents.save(self.db, doc, path, data, None)
        self.assert_sample('dart_original')

    def test_backfill_invalid_settings_leave_counts_unchanged(self):
        doc, path, data = self.filing()
        documents.save(self.db, doc, path, data, None)
        self.live()
        self.db.execute('DELETE FROM pipeline.outbox')
        self.factory.side_effect = lambda bucket, prefix: S3Archives(self.client, bucket, prefix)
        counts = 'SELECT (SELECT count(*) FROM pipeline.snapshots), (SELECT count(*) FROM pipeline.outbox)'
        before = self.db.execute(counts).fetchone()
        for setting, value in [('DART_ARCHIVE_STORAGE', 'S3'), ('DART_S3_PREFIX', '/crawler/dart')]:
            with self.subTest(setting=setting), patch.dict(os.environ, {setting: value}), self.connect() as reader:
                with self.assertRaisesRegex(ValueError, setting):
                    reconcile(reader, self.db, (), self.root)
                self.assertEqual(self.db.execute(counts).fetchone(), before)

    def test_backfill_checks_remote_content_and_errors(self):
        doc, path, data = self.filing()
        documents.save(self.db, doc, path, data, None)
        self.db.execute('DELETE FROM pipeline.outbox')
        key = next(iter(self.client.objects))
        del self.client.objects[key]
        with self.connect() as reader:
            self.assertEqual(reconcile(reader, self.db, (), self.root), (0, 1))
            self.client.objects[key] = b'broken'
            self.assertEqual(reconcile(reader, self.db, (), self.root), (0, 1))
            with patch.object(self.client, 'get_object', side_effect=error(403, 'AccessDenied')):
                with self.assertRaises(StorageUnavailable):
                    reconcile(reader, self.db, (), self.root)
            self.client.objects[key] = data
            self.assertEqual(reconcile(reader, self.db, (), self.root), (1, 0))
            self.assertEqual(reconcile(reader, self.db, (), self.root), (0, 0))

    def test_inventory_copy_and_restore_preserve_all_versions(self):
        local = LocalArchives(self.root)
        doc, path, data = self.filing()
        with patch.dict(os.environ, DART_ARCHIVE_STORAGE='local'):
            documents.save(self.db, doc, path, data, None)
            documents.save(self.db, doc, path, revision(doc, '<version/>'), None)
        with self.assertRaises(FileNotFoundError):
            compare(self.db, local, self.store)
        self.assertEqual(compare(self.db, local, self.store, copy=True), 2)
        self.assertEqual(compare(self.db, local, self.store), 2)
        path.rename(path.with_suffix('.backup'))
        self.assertEqual(compare(self.db, self.store, local, copy=True), 2)
        self.assertEqual(path.read_bytes(), data)
        self.assertEqual(self.one('SELECT count(*) FROM pipeline.outbox'), 2)

    def test_invalid_configuration_and_keys(self):
        with patch.dict(os.environ, DART_ARCHIVE_STORAGE='other'):
            with self.assertRaises(ValueError):
                storage_for(self.root)
        with self.assertRaises(ValueError):
            S3Archives(self.client, 'test', '../tenant')
        for store in (LocalArchives(self.root), self.store):
            with self.assertRaises(ValueError):
                store.read('../other.zip')

    def test_sdk_request_contract(self):
        import boto3
        from botocore.stub import Stubber

        client = boto3.client('s3', region_name='us-east-1', aws_access_key_id='test',
                              aws_secret_access_key='test')
        store = S3Archives(client, 'test-bucket', '')
        doc, path, data = self.filing()
        key = path.relative_to(self.root / 'data' / 'dart').as_posix()
        params = dict(Bucket='test-bucket', Key=key)
        checksum = base64.b64encode(hashlib.sha256(data).digest()).decode()
        with Stubber(client) as stub:
            stub.add_response('put_object', {}, dict(**params, Body=data, ContentType='application/zip',
                                                    IfNoneMatch='*', ChecksumSHA256=checksum))
            stub.add_response('get_object', {'Body': io.BytesIO(data), 'ContentLength': len(data)}, params)
            store.put(key, data)
            self.assertEqual(store.read(key), data)
            stub.assert_no_pending_responses()
