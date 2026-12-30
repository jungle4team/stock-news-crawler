"""Immutable DART archive storage shared by collection and reconciliation."""

import hashlib
import io
import re
import zipfile
import zlib

from pipeline.storage import storage_for

INVALID = (zipfile.BadZipFile, zlib.error, EOFError, RuntimeError, ValueError)


def validate(data, number):
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        primary = [f for f in archive.infolist() if f.filename == number + '.xml']
        if len(primary) != 1 or not primary[0].file_size:
            raise zipfile.BadZipFile('missing or ambiguous primary file')
        if archive.testzip() is not None:
            raise zipfile.BadZipFile('invalid CRC')


def verify(root, number, body, *, store=None):
    archive = body['archive']
    relative = archive['relative_path']
    digest = archive['sha256']
    if (
        not re.fullmatch('[0-9]{14}', number)
        or not re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', body['receipt_date'])
        or not re.fullmatch('[0-9a-f]{64}', digest)
        or relative
        not in (
            f'{body["receipt_date"]}/{number}.zip',
            f'{body["receipt_date"]}/{number}.{digest}.zip',
        )
    ):
        raise ValueError('invalid archive path')
    data = (store or storage_for(root)).read(relative)
    if len(data) != archive['size_bytes'] or hashlib.sha256(data).hexdigest() != digest:
        raise ValueError('archive mismatch')
    validate(data, number)
    return data
