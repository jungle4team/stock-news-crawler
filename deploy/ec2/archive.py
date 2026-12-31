"""Copy only DART ZIPs and the daily marker. Run with collectors stopped, in private directories."""
import argparse
import hashlib
import os
import re
import shutil
import stat
import sys
import tarfile
import tempfile
import zipfile
import zlib
from datetime import date
from pathlib import Path

MARKER = 'kr.jay.stock-news.dart-20261228.last'
NAME = re.compile(r'dart/([0-9]{4}-[0-9]{2}-[0-9]{2})/([0-9]{14})(?:\.([0-9a-f]{64}))?\.zip')


class Invalid(ValueError):
    """Only report fixed error messages, never paths or archive contents."""


def zip_name(name):
    match = NAME.fullmatch(name)
    if not match:
        raise Invalid('invalid DART path')
    day, number, suffix = match.groups()
    date.fromisoformat(day)
    return number, suffix


def data_root(directory):
    if directory.is_symlink() or not directory.is_dir():
        raise Invalid('expected a data directory')
    root = directory.resolve(strict=True)
    # st_dev alone cannot identify a same-device Linux bind mount.
    if sys.platform.startswith('linux'):
        with open('/proc/self/mountinfo', 'rb') as mounts:
            for line in mounts:
                raw = re.sub(rb'\\([0-7]{3})', lambda m: bytes([int(m[1], 8)]), line.split()[4])
                mount = Path(os.fsdecode(raw))
                if mount == root / MARKER or mount.is_relative_to(root / 'dart'):
                    raise Invalid('nested mount')
    return root


def files(root):
    device = root.stat().st_dev

    def visit(path):
        info = path.lstat()
        if info.st_dev != device:
            raise Invalid('nested mount')
        if path == root / 'dart' and not stat.S_ISDIR(info.st_mode):
            raise Invalid('invalid dart directory')
        if stat.S_ISDIR(info.st_mode) and path.name != MARKER:
            if path.is_mount():
                raise Invalid('nested mount')
            for child in sorted(path.iterdir()):
                yield from visit(child)
        elif not stat.S_ISREG(info.st_mode):
            raise Invalid('link or special file in archive tree')
        elif path.name.endswith('.zip') or path == root / MARKER:
            name = path.relative_to(root).as_posix()
            if name != MARKER:
                zip_name(name)
            if info.st_nlink != 1:
                raise Invalid('hard-linked data file')
            yield name, path

    for path in (root / 'dart', root / MARKER):
        if os.path.lexists(path):
            yield from visit(path)


def regular(path, flags):
    """Opener for input files. Never read through symlinks or from devices."""
    info = os.lstat(path)
    if not stat.S_ISREG(info.st_mode):
        raise Invalid('expected a regular input file')
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK)
    if not os.path.samestat(info, os.fstat(fd)):
        os.close(fd)
        raise Invalid('input changed during read')
    return fd


def check(file, name, expected=None):
    size = os.fstat(file.fileno()).st_size
    if name == MARKER:
        if not re.fullmatch(rb'[0-9]{4}-[0-9]{2}-[0-9]{2}\r?\n?', value := file.read(13)):
            raise Invalid('invalid daily marker')
        date.fromisoformat(value.decode().strip())
    else:
        number, suffix = zip_name(name)
        if expected and size != expected[0]:
            raise Invalid('ZIP size mismatch')
        if expected or suffix:
            digest = hashlib.sha256()
            for block in iter(lambda: file.read(1024 * 1024), b''):
                digest.update(block)
            if digest.hexdigest() != (suffix or expected[1]):
                raise Invalid('ZIP hash mismatch')
        with zipfile.ZipFile(file) as archive:
            for member in archive.infolist():
                path = member.orig_filename.replace('\\', '/')
                if (path.startswith('/') or '..' in path.split('/') or '\x00' in path
                        or stat.S_ISLNK(member.external_attr >> 16)):
                    raise Invalid('unsafe ZIP member')
            primary = [i for i in archive.infolist() if i.filename == number + '.xml']
            if len(primary) != 1 or not primary[0].file_size:
                raise Invalid('missing or ambiguous primary XML')
            if archive.testzip() is not None:
                raise Invalid('invalid ZIP checksum')
    file.seek(0)
    return size


def pack(directory, output):
    root = data_root(directory)
    if os.path.lexists(output):
        raise Invalid('tar destination exists')
    count = total = 0
    with tempfile.NamedTemporaryFile(dir=output.parent) as tmp:
        with tarfile.open(fileobj=tmp, mode='w|', format=tarfile.USTAR_FORMAT) as tar:
            for name, path in files(root):
                with open(path, 'rb', opener=regular) as src:
                    entry = tarfile.TarInfo(name)
                    entry.mode = 0o600
                    entry.size = check(src, name)
                    tar.addfile(entry, src)
                    tar.members.clear()  # Bound memory on older Python with large DART histories.
                    count += 1
                    total += entry.size
        tmp.flush()
        os.link(tmp.name, output)  # Publish the complete tar without replacing an existing file.
    print(f'packed files={count} bytes={total}')


def unpack(source, directory):
    directory.mkdir(mode=0o700, exist_ok=True)
    root = data_root(directory)
    if any(root.iterdir()):
        raise Invalid('destination is not empty')
    count = total = 0
    with tempfile.TemporaryDirectory(dir=root) as staging:
        with open(source, 'rb', opener=regular) as src, tarfile.open(fileobj=src, mode='r:') as tar:
            while (entry := tar.next()) is not None:
                tar.members.clear()
                if entry.type not in (tarfile.REGTYPE, tarfile.AREGTYPE) or entry.issparse():
                    raise Invalid('only regular tar members are allowed')
                if entry.name != MARKER:
                    zip_name(entry.name)
                if entry.size < 0 or entry.offset_data + entry.size > os.fstat(src.fileno()).st_size:
                    raise Invalid('invalid tar entry size')
                target = Path(staging) / entry.name
                target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                # Never extract tar metadata, links or permissions. Exclusive creation rejects duplicates.
                with tar.extractfile(entry) as data, target.open('x+b') as out:
                    shutil.copyfileobj(data, out, 1024 * 1024)
                    out.seek(0)
                    if check(out, entry.name) != entry.size:
                        raise Invalid('incomplete tar entry')
                count += 1
                total += entry.size
        for path in Path(staging).iterdir():
            if os.path.lexists(root / path.name):
                raise Invalid('destination changed during unpack')
            path.rename(root / path.name)
    print(f'unpacked files={count} bytes={total}')


def verify(directory, manifest):
    root = data_root(directory)
    expected = {}
    with open(manifest, encoding='ascii', opener=regular) as rows:
        for row in rows:
            path, size, digest = row.rstrip('\n').split('\t')
            if not path.startswith('data/') or not re.fullmatch('[1-9][0-9]*', size):
                raise Invalid('invalid manifest path or size')
            name = path[5:]
            _, suffix = zip_name(name)
            if not re.fullmatch('[0-9a-f]{64}', digest) or (suffix and suffix != digest):
                raise Invalid('invalid manifest digest')
            record = (int(size), digest)
            if expected.setdefault(name, record) != record:
                raise Invalid('conflicting versions at one path')
    registered = len(expected)
    extra = total = 0
    for name, path in files(root):
        record = expected.pop(name, None)
        with open(path, 'rb', opener=regular) as src:
            size = check(src, name, record)
        if name != MARKER:
            total += size
            extra += record is None
    if expected:
        raise Invalid(f'missing registered ZIPs={len(expected)}')
    print(f'verified registered={registered} extra={extra} zip_bytes={total}')


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    actions = {'pack': pack, 'unpack': unpack, 'verify': verify}
    parser.add_argument('action', choices=actions)
    parser.add_argument('source', type=Path)
    parser.add_argument('target', type=Path)
    args = parser.parse_args()
    try:
        actions[args.action](args.source, args.target)
    except Invalid as exc:
        sys.exit(f'{args.action} failed: {exc}')
    except (OSError, ValueError, RuntimeError, EOFError, tarfile.TarError, zipfile.BadZipFile, zlib.error) as exc:
        sys.exit(f'{args.action} failed: {type(exc).__name__}')
