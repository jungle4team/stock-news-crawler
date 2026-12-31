"""Validate a CI release without extracting its members or executing its code."""
import hashlib
from pathlib import Path
import re
import sys
import tarfile


def verify(root, revision, *, with_image=False):
    if not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("invalid commit")
    expected = {"release.tar.gz", "release.sha256"}
    if with_image:
        expected.update({"worker.tar.gz", "worker.sha256"})
    if {p.name for p in root.iterdir()} != expected:
        raise ValueError("unexpected release file set")
    archive = root / "release.tar.gz"
    checksum = root / "release.sha256"
    if any(p.is_symlink() or not p.is_file() for p in (archive, checksum)):
        raise ValueError("expected regular files")
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    if checksum.read_bytes() != f"{digest}  release.tar.gz\n".encode():
        raise ValueError("checksum mismatch")
    with tarfile.open(archive, "r:gz") as tar:
        seen = set()
        for member in tar:
            name = member.name
            if (not member.isfile() or name in seen or name.startswith("/") or
                    any(not part or part.startswith(".") or part in {"private", "data"}
                        for part in name.split("/")) or
                    name.endswith((".dump", ".env", ".key", ".dsn", ".zip", ".tsv", ".log"))):
                raise ValueError("unsafe or unexpected file")
            seen.add(name)
        required = {"REVISION", "deploy/ec2/Dockerfile", "deploy/ec2/prepare.sh",
                    "pipeline/archive.py", "crawler.py", "schema.sql"}
        if not required <= seen or tar.extractfile("REVISION").read() != f"{revision}\n".encode():
            raise ValueError("incomplete release or incorrect revision")
    if not with_image:
        return digest
    image, check = root / "worker.tar.gz", root / "worker.sha256"
    if any(p.is_symlink() or not p.is_file() for p in (image, check)):
        raise ValueError("expected regular image files")
    worker = hashlib.sha256()
    with image.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            worker.update(chunk)
    if check.read_bytes() != f"{worker.hexdigest()}  worker.tar.gz\n".encode():
        raise ValueError("worker checksum mismatch")
    # The approval job binds both artifacts to a single comparison value.
    return hashlib.sha256(bytes.fromhex(digest) + worker.digest()).hexdigest()


if __name__ == "__main__":
    print(verify(Path(sys.argv[1]), sys.argv[2], with_image=True))
