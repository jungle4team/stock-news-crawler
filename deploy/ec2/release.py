"""Validate a CI release without extracting its members or executing its code."""
import hashlib
from pathlib import Path
import re
import sys
import tarfile


def verify(root, revision):
    if not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("invalid commit")
    if {p.name for p in root.iterdir()} != {"release.tar.gz", "release.sha256"}:
        raise ValueError("expected only the archive and its checksum")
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
    return digest


if __name__ == "__main__":
    print(verify(Path(sys.argv[1]), sys.argv[2]))
