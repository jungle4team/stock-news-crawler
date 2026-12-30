"""Immutable DART archive storage shared by collection and reconciliation."""

import hashlib
import io
import os
import re
import tempfile
import zipfile
import zlib
from pathlib import Path

INVALID = (zipfile.BadZipFile, zlib.error, EOFError, RuntimeError, ValueError)


def validate(data, number):
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        primary = [f for f in archive.infolist() if f.filename == number + '.xml']
        if len(primary) != 1 or not primary[0].file_size:
            raise zipfile.BadZipFile('missing or ambiguous primary file')
        if archive.testzip() is not None:
            raise zipfile.BadZipFile('invalid CRC')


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


def verify(root, number, body):
    archive = body['archive']
    relative = archive['relative_path']
    digest = archive['sha256']
    base = root / 'data' / 'dart'
    path = base / relative
    if (
        not re.fullmatch('[0-9]{14}', number)
        or not re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', body['receipt_date'])
        or not re.fullmatch('[0-9a-f]{64}', digest)
        or relative
        not in (
            f'{body["receipt_date"]}/{number}.zip',
            f'{body["receipt_date"]}/{number}.{digest}.zip',
        )
        or not path.resolve().is_relative_to(base.resolve())
    ):
        raise ValueError('invalid archive path')
    data = path.read_bytes()
    if len(data) != archive['size_bytes'] or hashlib.sha256(data).hexdigest() != digest:
        raise ValueError('archive mismatch')
    validate(data, number)
