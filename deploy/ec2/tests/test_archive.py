"""Synthetic archives only. Run python3 -m unittest discover -s deploy/ec2/tests."""
import hashlib
import io
import os
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path


CLI = Path(__file__).resolve().parents[1] / 'archive.py'
MARKER = 'kr.jay.stock-news.dart-20261228.last'
ID = '20261228000001'
PREFIX = 'dart/2026-12-28/' + ID
NAME = PREFIX + '.zip'


def make_zip(content=b'payload', number=ID):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, 'w') as bundle:
        bundle.writestr(number + '.xml', content)
    return stream.getvalue()


def row(name, data):
    return f'data/{name}\t{len(data)}\t{hashlib.sha256(data).hexdigest()}\n'


class ArchiveTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.data = self.root / 'data'
        self.target = self.root / 'restored'
        self.tar = self.root / 'files.tar'
        self.manifest = self.root / 'manifest.tsv'
        self.file = self.data / NAME
        self.file.parent.mkdir(parents=True)
        self.zip = make_zip()
        self.file.write_bytes(self.zip)
        self.manifest.write_text(row(NAME, self.zip))

    def cli(self, action, source, dest, *, fails=False):
        result = subprocess.run([sys.executable, '-B', CLI, action, source, dest],
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode != 0, fails, result.stderr or result.stdout)
        self.assertNotIn('Traceback', result.stderr)
        self.assertNotIn(str(self.root), result.stderr + result.stdout)
        self.assertNotIn(ID, result.stderr + result.stdout)
        return result.stdout

    def test_round_trip_versions_marker_and_allowlist(self):
        current = make_zip(b'updated')
        name = f'{PREFIX}.{hashlib.sha256(current).hexdigest()}.zip'
        (self.data / name).write_bytes(current)
        (self.data / MARKER).write_text('2026-12-29\n')
        (self.data / '.env').write_text('excluded')
        (self.data / 'debug.log').write_text('excluded')
        self.file.with_suffix('.part').write_bytes(b'excluded')
        self.cli('pack', self.data, self.tar)
        with tarfile.open(self.tar) as bundle:
            self.assertCountEqual(bundle.getnames(), [MARKER, NAME, name])
        self.cli('unpack', self.tar, self.target)
        self.assertEqual((self.target / MARKER).read_bytes(), b'2026-12-29\n')
        self.assertIn('extra=1', self.cli('verify', self.target, self.manifest))
        self.manifest.write_text(row(NAME, self.zip) * 2 + row(name, current))
        self.assertIn('registered=2 extra=0', self.cli('verify', self.target, self.manifest))
        self.assertEqual((self.target / name).read_bytes(), current)

    def test_refuse_overwrite_or_nonempty_destination(self):
        self.cli('pack', self.data, self.tar)
        self.cli('pack', self.data, self.tar, fails=True)
        self.cli('unpack', self.tar, self.data, fails=True)
        self.assertEqual(self.file.read_bytes(), self.zip)

    def test_bad_manifest(self):
        good = row(NAME, self.zip)
        for bad in [row('../outside.zip', self.zip), row(PREFIX + '1.zip', self.zip),
                    good.replace(f'\t{len(self.zip)}\t', '\t1\t'),
                    row(NAME, make_zip(b'changed')), good + row(NAME, b'bad'),
                    row(f'{PREFIX}.{"0" * 64}.zip', self.zip),
                    row(NAME.replace(ID, '20261228000002'), self.zip)]:
            with self.subTest(row=bad):
                self.manifest.write_text(bad)
                self.cli('verify', self.data, self.manifest, fails=True)

    def test_crc_primary_and_hash_name(self):
        for invalid in [self.zip.replace(b'payload', b'corrupt'), make_zip(b''),
                        make_zip(number='123'), b'bad zip']:
            self.file.write_bytes(invalid)
            self.manifest.write_text(row(NAME, invalid))
            self.cli('verify', self.data, self.manifest, fails=True)
            self.cli('pack', self.data, self.tar, fails=True)
            self.assertFalse(self.tar.exists())
        self.file.write_bytes(self.zip)
        self.file.rename(self.data / (PREFIX + '.' + '0' * 64 + '.zip'))
        self.cli('pack', self.data, self.tar, fails=True)

    def test_source_links(self):
        external = self.root / 'private.zip'
        self.file.rename(external)
        self.file.symlink_to(external)
        self.cli('pack', self.data, self.tar, fails=True)
        self.cli('verify', self.data, self.manifest, fails=True)
        self.file.unlink()
        os.link(external, self.file)
        self.cli('pack', self.data, self.tar, fails=True)

    def test_unsafe_inner_zip(self):
        with zipfile.ZipFile(self.file, 'a') as archive:
            archive.writestr('../outside', b'bad')
        self.manifest.write_text(row(NAME, self.file.read_bytes()))
        self.cli('verify', self.data, self.manifest, fails=True)

    def test_reject_bad_tar_members_without_leaving_partial_data(self):
        for name, kind in [('../outside', tarfile.REGTYPE), ('/outside', tarfile.REGTYPE),
                           (NAME, tarfile.REGTYPE), ('dart/link', tarfile.SYMTYPE),
                           (MARKER, tarfile.LNKTYPE), (MARKER, tarfile.REGTYPE)]:
            with self.subTest(name=name, kind=kind):
                with tarfile.open(self.tar, 'w') as tar:
                    valid = tarfile.TarInfo(NAME)
                    valid.size = len(self.zip)
                    tar.addfile(valid, io.BytesIO(self.zip))
                    malicious = tarfile.TarInfo(name)
                    malicious.type = kind
                    if kind != tarfile.REGTYPE:
                        malicious.linkname = '../outside'
                    tar.addfile(malicious)
                self.cli('unpack', self.tar, self.target, fails=True)
                self.assertEqual(list(self.target.iterdir()), [])
                self.assertFalse((self.root / 'outside').exists())
