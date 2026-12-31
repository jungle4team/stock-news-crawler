#!/usr/bin/env bash
# Export committed application files plus this deployment overlay. No worktree secrets.
set -euo pipefail
umask 077
dest=${1:?absolute path to a new directory}
[[ "$dest" == /* && ! -e "$dest" ]] || { echo "Expected a new absolute path" >&2; exit 1; }
cd -P "$(dirname "$0")/../.."
rev=$(git rev-parse --verify 'HEAD^{commit}')
git cat-file -e "$rev:pipeline/archive.py"
git cat-file -e "$rev:disclosure/intraday.py"
export COPYFILE_DISABLE=1
mkdir -m 700 "$dest"
mkdir -p "$dest/release/deploy/ec2"
git archive "$rev" news macro disclosure pipeline crawler.py history.py continue_history.py \
  categories.py monitor.py monitor.html requirements.txt requirements-publisher.txt \
  schema.sql history.sql | tar -xf - -C "$dest/release"
if git cat-file -e "$rev:requirements-s3.txt" 2>/dev/null; then
  git show "$rev:requirements-s3.txt" >"$dest/release/requirements-s3.txt"
fi
cd deploy/ec2
for item in Dockerfile Dockerfile.dockerignore compose.yaml archive.py run.py smoke.py \
    release.py update.py verify.sql manifest.sql health.sql prepare.sh export.sh control.sh README.md \
    jay-job@.service jay-news.timer jay-dart-daily.timer jay-macro.timer \
    jay-restart.conf jay-monitor.conf; do
  [[ -f "$item" && ! -L "$item" ]]
  cp "$item" "$dest/release/deploy/ec2/"
done
cd "$dest"
printf '%s\n' "$rev" >release/REVISION
# Normalize metadata so the byte-for-byte tested package can be reproduced.
python3 - <<'PYTHON'
import gzip
import tarfile
from pathlib import Path
root = Path("release")
with open("release.tar.gz", "xb") as out, gzip.GzipFile(filename="", mode="wb", fileobj=out, mtime=0) as gz:
    with tarfile.open(fileobj=gz, mode="w|", format=tarfile.USTAR_FORMAT) as tar:
        for path in sorted(root.rglob("*")):
            if path.is_symlink():
                raise SystemExit("release cannot contain symlinks")
            if path.is_dir():
                continue
            if not path.is_file() or path.suffix not in {
                ".py", ".sql", ".html", ".txt", ".csv", ".yaml", ".sh", ".md", ".dockerignore",
                ".timer", ".service", ".conf"
            } and path.name not in {"Dockerfile", "REVISION"}:
                raise SystemExit("unexpected release member")
            item = tarfile.TarInfo(path.relative_to(root).as_posix())
            item.size = path.stat().st_size
            item.mode = 0o755 if path.suffix == ".sh" else 0o644
            with path.open("rb") as src:
                tar.addfile(item, src)
PYTHON
if command -v sha256sum >/dev/null; then
  sha256sum release.tar.gz >release.sha256
else
  shasum -a 256 release.tar.gz >release.sha256
fi
echo "Packaged collector revision $rev. Transfer release.tar.gz and release.sha256 separately from data."
