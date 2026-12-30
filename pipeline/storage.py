"""Immutable archive keys shared by the collector and the initial backfill."""

import base64
import hashlib
import os
import re
import tempfile
from functools import lru_cache
from pathlib import Path


class StorageUnavailable(Exception):
    """Stop rather than treating a storage outage as a missing or invalid archive."""


def check_key(relative):
    if not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}/[0-9]{14}(?:\.[0-9a-f]{64})?\.zip', relative):
        raise ValueError('invalid archive key')


class LocalArchives:
    local = True

    def __init__(self, root):
        self.base = root / 'data' / 'dart'

    def path(self, relative):
        check_key(relative)
        path = self.base / relative
        if path.is_symlink() or not path.resolve().is_relative_to(self.base.resolve()):
            raise ValueError('invalid archive path')
        return path

    def read(self, relative):
        return self.path(relative).read_bytes()

    def put(self, relative, data):
        install(self.path(relative), data)


class S3Archives:
    local = False

    def __init__(self, client, bucket, prefix):
        self.client = client
        if not bucket or '/' in bucket or (prefix and any(
                part in ('', '.', '..') for part in prefix.rstrip('/').split('/'))):
            raise ValueError('invalid DART_S3_BUCKET or DART_S3_PREFIX')
        self.bucket = bucket
        self.prefix = prefix.rstrip('/')

    def _params(self, relative):
        check_key(relative)
        key = f'{self.prefix}/{relative}' if self.prefix else relative
        return dict(Bucket=self.bucket, Key=key)

    def read(self, relative):
        from botocore.exceptions import BotoCoreError, ClientError

        try:
            result = self.client.get_object(**self._params(relative))
            stream = result['Body']
            try:
                data = stream.read()
            finally:
                stream.close()
            if len(data) != result['ContentLength']:
                raise StorageUnavailable('incomplete S3 response')
            return data
        except ClientError as exc:
            if exc.response['Error']['Code'] in ('NoSuchKey', '404'):
                raise FileNotFoundError(relative) from None
            raise StorageUnavailable('S3 read failed') from None
        except (BotoCoreError, OSError):
            raise StorageUnavailable('S3 read failed') from None

    def put(self, relative, data):
        from botocore.exceptions import BotoCoreError, ClientError

        checksum = base64.b64encode(hashlib.sha256(data).digest()).decode('ascii')
        try:
            self.client.put_object(**self._params(relative), Body=data, IfNoneMatch='*',
                                   ChecksumSHA256=checksum, ContentType='application/zip')
        except ClientError as exc:
            if exc.response['ResponseMetadata']['HTTPStatusCode'] != 412:
                raise StorageUnavailable('S3 write failed') from None
            # A retry or another writer may already own this name.
            if self.read(relative) != data:
                raise FileExistsError(relative) from None
        except (BotoCoreError, OSError):
            raise StorageUnavailable('S3 write failed') from None


@lru_cache(maxsize=2)
def s3_store(bucket, prefix):
    import boto3
    from botocore.config import Config

    client = boto3.client('s3', config=Config(connect_timeout=4, read_timeout=30,
                                               retries={'total_max_attempts': 3, 'mode': 'standard'}))
    return S3Archives(client, bucket, prefix)


def storage_for(root):
    mode = os.environ.get('DART_ARCHIVE_STORAGE', 'local')
    if mode == 'local':
        return LocalArchives(root)
    if mode == 's3':
        return s3_store(os.environ['DART_S3_BUCKET'], os.environ.get('DART_S3_PREFIX', ''))
    raise ValueError('DART_ARCHIVE_STORAGE must be local or s3')


def read_optional(store, relative):
    try:
        return store.read(relative)
    except FileNotFoundError:
        return None


def install(path, data):
    """Link a complete temporary file without replacing any earlier version."""
    if path.exists():
        if path.is_symlink() or path.read_bytes() != data:
            raise FileExistsError
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    # Hard links share permissions, so let the umask apply when creating the file.
    with tempfile.TemporaryDirectory(dir=path.parent) as directory:
        temp = Path(directory) / 'archive'
        with temp.open('xb') as file:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
        try:
            os.link(temp, path)
        except FileExistsError:
            if path.is_symlink() or path.read_bytes() != data:
                raise
