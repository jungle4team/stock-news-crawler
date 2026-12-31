from pathlib import Path
import hashlib
import io
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import call, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ec2"))
import update
from release import verify

SHA = "a" * 40


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "bundle"
        self.host = Path(temp.name) / "install"
        self.root.mkdir()

    def bundle(self, extra=None):
        files = {p: b"test" for p in ("deploy/ec2/Dockerfile", "deploy/ec2/prepare.sh",
                 "deploy/ec2/update.py", "deploy/ec2/release.py", "deploy/ec2/archive.py",
                 "deploy/ec2/compose.yaml", "pipeline/archive.py", "crawler.py", "schema.sql")}
        files["REVISION"] = (SHA + "\n").encode()
        path = self.root / "release.tar.gz"
        with tarfile.open(path, "w:gz") as archive:
            for name, data in files.items():
                file = self.host / name
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_bytes(data)
                entry = tarfile.TarInfo(name)
                entry.size = len(data)
                archive.addfile(entry, io.BytesIO(data))
            if extra:
                archive.addfile(tarfile.TarInfo(extra))
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        (self.root / "release.sha256").write_text(f"{digest}  release.tar.gz\n")
        return digest

    def test_code_only(self):
        digest = self.bundle()
        (self.host / "crawler.py").write_text("old")
        build = update.unpack(self.root, SHA, digest, self.host)
        self.assertEqual((build / "crawler.py").read_bytes(), b"test")
        self.assertEqual((self.host / "crawler.py").read_text(), "old")

    def test_reject_wrong_commit_digest_or_checksum(self):
        self.bundle()
        with self.assertRaises(ValueError):
            verify(self.root, "b" * 40)
        with self.assertRaises(ValueError):
            update.unpack(self.root, SHA, "0" * 64, self.host)
        (self.root / "release.sha256").write_text("bad")
        with self.assertRaises(ValueError):
            verify(self.root, SHA)

    def test_reject_unexpected_contents(self):
        for name in ("../escape", "/abs", "private/key", ".env", "backup.dump", "crawler.py"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.bundle(name)
                verify(self.root, SHA)

    def test_reject_schema_change(self):
        digest = self.bundle()
        (self.host / "schema.sql").write_text("previous")
        with self.assertRaisesRegex(ValueError, "maintenance"):
            update.unpack(self.root, SHA, digest, self.host)


class SwitchTests(unittest.TestCase):
    def setUp(self):
        for name in ("run", "image_id", "active", "restart", "check_image"):
            mock = patch.object(update, name)
            setattr(self, name, mock.start())
            self.addCleanup(mock.stop)
        self.image_id.side_effect = ["old", "new"]
        self.active.side_effect = lambda name: name == "monitor"

    def test_only_running_daemons(self):
        update.switch("candidate")
        self.restart.assert_called_once_with(["monitor"], "new")
        self.assertEqual(self.check_image.call_args_list, [call("candidate"), call(update.LIVE)])

    def test_bad_candidate_leaves_live_tag_unchanged(self):
        self.check_image.side_effect = ValueError
        with self.assertRaises(ValueError):
            update.switch("candidate")
        self.run.assert_not_called()
        self.restart.assert_not_called()

    def test_restore_on_unhealthy_worker(self):
        self.restart.side_effect = [RuntimeError, None]
        with self.assertRaises(RuntimeError):
            update.switch("candidate")
        self.run.assert_called_with("docker", "image", "tag", "old", update.LIVE)
        self.restart.assert_called_with(["monitor"], "old")
