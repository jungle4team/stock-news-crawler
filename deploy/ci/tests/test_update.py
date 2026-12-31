from pathlib import Path
import hashlib
import io
import json
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import call, mock_open, patch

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


    def test_validate_release_and_host_before_switch(self):
        digest = self.bundle()
        labels = {update.LABEL: SHA, update.HOST_LABEL: update.host_digest(self.host),
                  update.BOOT_LABEL: digest}
        with patch.object(update, "run", return_value=json.dumps(labels)):
            update.validate_image("candidate", SHA, self.host, digest)
            with self.assertRaisesRegex(ValueError, "revision"):
                update.validate_image("candidate", "b" * 40, self.host)
            with self.assertRaisesRegex(ValueError, "initial archive"):
                update.validate_image("candidate", SHA, self.host, "0" * 64)
            (self.host / "deploy/ec2/compose.yaml").write_text("local override")
            with self.assertRaisesRegex(ValueError, "maintenance"):
                update.validate_image("candidate", SHA, self.host)


class PullTests(unittest.TestCase):
    repo = "123456789012.dkr.ecr.ap-northeast-2.amazonaws.com/team/crawler"
    digest = "sha256:" + "f" * 64

    def test_reject_untrusted_ref_before_login(self):
        with patch.object(update.subprocess, "run") as command:
            for args in [(self.repo + ":tag", SHA, self.digest), ("other/repo", SHA, self.digest),
                         (self.repo, SHA, "latest"), (self.repo, SHA, self.digest + " extra"),
                         (self.repo, "bad", self.digest)]:
                with self.subTest(args=args), self.assertRaises(ValueError):
                    update.pull(*args)
            command.assert_not_called()

    def test_pull_by_digest_then_validate(self):
        with patch.object(update.subprocess, "run") as command, patch.object(update, "run") as docker, \
                patch.object(update, "validate_image") as validate:
            command.return_value.stdout = b"fixture-only"
            ref = update.pull(self.repo, SHA, self.digest)
            self.assertEqual(ref, f"{self.repo}@{self.digest}")
            token, login = command.call_args_list
            self.assertEqual(token.args[0], ["aws", "ecr", "get-login-password", "--region", "ap-northeast-2"])
            client = login.args[0][:3]
            self.assertEqual(client[:2], ["docker", "--config"])
            self.assertEqual(login.args[0][3:], ["login", "--username", "AWS", "--password-stdin",
                                                 self.repo.split("/")[0]])
            self.assertEqual(login.kwargs["input"], b"fixture-only")
            self.assertFalse(Path(client[2]).exists())
            docker.assert_called_once_with(*client, "image", "pull", ref)
            validate.assert_called_once_with(ref, SHA, update.HERE.parents[1], None)


class InstallationTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.host = Path(temp.name)
        self.here = self.host / "deploy/ec2"
        self.here.mkdir(parents=True)
        self.private = self.here / "private"
        (self.host / "REVISION").write_text(SHA + "\n")
        for name, kwargs in (("HERE", {"new": self.here}), ("Path", {"return_value": self.here}),
                             ("run", {}), ("pull", {"return_value": "candidate"}), ("switch", {}),
                             ("open", {"new": mock_open(), "create": True})):
            change = patch.object(update, name, **kwargs)
            setattr(self, name, change.start())
            self.addCleanup(change.stop)
        for obj, attr in [(update.os, "umask"), (update.os, "geteuid"), (update.fcntl, "flock")]:
            change = patch.object(obj, attr, return_value=0)
            change.start()
            self.addCleanup(change.stop)

    def test_bootstrap_once_only(self):
        args = ["--bootstrap", f"{PullTests.repo}@{PullTests.digest}", "e" * 64]
        update.main(args)
        self.pull.assert_called_once_with(PullTests.repo, SHA, PullTests.digest, "e" * 64)
        self.run.assert_called_with("docker", "image", "tag", "candidate", update.LIVE)
        self.private.mkdir()
        with self.assertRaisesRegex(SystemExit, "existing installation"):
            update.main(args)
        self.pull.assert_called_once()
        self.switch.assert_not_called()

    def test_deploy_requires_verified_restore_and_uses_local_repository(self):
        self.private.mkdir()
        (self.private / "verified").write_text("invalid")
        args = ["b" * 40, PullTests.digest]
        with self.assertRaisesRegex(SystemExit, "restore"):
            update.main(args)
        self.pull.assert_not_called()
        (self.private / "verified").write_text(SHA + "\n")
        (self.private / "ecr-repository").write_text(PullTests.repo + "\n")
        update.main(args)
        self.pull.assert_called_once_with(PullTests.repo, *args)
        self.switch.assert_called_once_with("candidate")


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
