"""Update an already commissioned collector. Never provision, migrate or enable jobs here."""
import fcntl
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time

from release import verify

HERE = Path(__file__).resolve().parent
LIVE = "jay-collector-worker:local"
PREVIOUS = "jay-collector-worker:previous"
DAEMONS = ("monitor", "dart-live", "publisher", "history")
LABEL = "org.opencontainers.image.revision"


def run(*args, env=None, capture=False):
    p = subprocess.run(args, check=True, text=True, env=env, cwd=HERE,
                       stdout=subprocess.PIPE if capture else None)
    return p.stdout.strip() if capture else None


def unpack(root, revision, digest, installed):
    if verify(root, revision) != digest:
        raise ValueError("wrong deployment digest")
    build = root / "source"
    build.mkdir(mode=0o700)
    # Only regular files with checked relative names. Ignore tar owner and mode.
    with tarfile.open(root / "release.tar.gz", "r:gz") as tar:
        for item in tar:
            dest = build / item.name
            dest.parent.mkdir(parents=True, exist_ok=True)
            with tar.extractfile(item) as src, dest.open("xb") as dst:
                shutil.copyfileobj(src, dst)
    # This path replaces only the image. Host configuration and DB migrations
    # require a separate maintenance operation and a fresh restore rehearsal.
    def host_files(base):
        paths = {p.relative_to(base) for part in ("news", "pipeline", "disclosure", "macro")
                 for p in (base / part).rglob("*.sql")}
        paths.update(p.relative_to(base) for p in base.glob("*.sql"))
        paths.update(p.relative_to(base) for p in (base / "deploy/ec2").iterdir()
                     if p.is_file() and p.suffix in {".yaml", ".conf", ".timer", ".service", ".sh", ".sql"})
        paths.update(map(Path, ("deploy/ec2/update.py", "deploy/ec2/release.py", "deploy/ec2/archive.py")))
        return paths

    paths = host_files(installed)
    if paths != host_files(build) or any(
            (installed / p).read_bytes() != (build / p).read_bytes() for p in paths):
        raise ValueError("host or SQL change requires a maintenance deployment")
    return build


def image_id(tag):
    return run("docker", "image", "inspect", "--format", "{{.Id}}", tag, capture=True)


def check_image(image):
    env = dict(os.environ, JAY_WORKER_IMAGE=image)
    for cmd in (("check",), ("monitor", "check-reader")):
        run("docker", "compose", "run", "--rm", "-T", "--no-deps", *cmd, env=env)


def active(job):
    return subprocess.run(["systemctl", "is-active", "--quiet", f"jay-job@{job}.service"]).returncode == 0


def ready(job, expected):
    state = subprocess.run(
        ["docker", "inspect", "--format",
         "{{.Image}} {{.State.Running}} {{if .State.Health}}{{.State.Health.Status}}{{end}}",
         f"jay-{job}"], text=True, capture_output=True,
    )
    fields = state.stdout.split()
    return (state.returncode == 0 and fields[:2] == [expected, "true"] and
            (job != "monitor" or fields[2:] == ["healthy"]))


def restart(jobs, expected):
    for job in jobs:
        run("systemctl", "restart", f"jay-job@{job}.service")
    if not jobs:
        return
    for _ in range(45):
        if all(ready(job, expected) for job in jobs):
            time.sleep(3)
            if all(ready(job, expected) for job in jobs):
                return
        time.sleep(2)
    raise RuntimeError("worker startup check failed")


def switch(candidate):
    old, new = image_id(LIVE), image_id(candidate)
    check_image(candidate)
    if old == new:
        print("Worker image already current")
        return
    jobs = [job for job in DAEMONS if active(job)]
    run("docker", "image", "tag", old, PREVIOUS)
    try:
        run("docker", "image", "tag", new, LIVE)
        restart(jobs, new)
        check_image(LIVE)
    except (Exception, KeyboardInterrupt):
        print("Restoring previous worker image", file=sys.stderr)
        run("docker", "image", "tag", old, LIVE)
        restart(jobs, old)
        raise
    print("Worker verified:", new)


def main(args):
    if os.geteuid() or HERE != Path("/opt/jay-collector/deploy/ec2"):
        raise SystemExit("Requires the commissioned EC2 installation")
    os.umask(0o077)
    run("bash", "control.sh", "preflight")
    revision_file = HERE.parents[1] / "REVISION"
    if not revision_file.read_bytes().strip() or (HERE / "private/verified").read_bytes() != revision_file.read_bytes():
        raise SystemExit("First restore must be verified before CD")
    with open("/run/lock/jay-collector-control.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args == ["--rollback"]:
            return switch(PREVIOUS)
        if len(args) != 3:
            raise SystemExit("Expected bucket, revision, digest")
        bucket, revision, digest = args
        if not (re.fullmatch("[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", bucket)
                and re.fullmatch("[0-9a-f]{40}", revision)
                and re.fullmatch("[0-9a-f]{64}", digest)):
            raise SystemExit("Invalid release arguments")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            uri = f"s3://{bucket}/stock-news-crawler/{revision}/{digest}.tar.gz"
            run("aws", "s3", "cp", uri, str(root / "release.tar.gz"), "--only-show-errors")
            (root / "release.sha256").write_text(f"{digest}  release.tar.gz\n")
            build = unpack(root, revision, digest, HERE.parents[1])
            tag = f"jay-collector-worker:candidate-{revision}"
            run("docker", "build", "--label", f"{LABEL}={revision}", "-f",
                str(build / "deploy/ec2/Dockerfile"), "-t", tag, str(build))
            try:
                switch(tag)
            finally:
                subprocess.run(["docker", "image", "rm", tag], check=False)


if __name__ == "__main__":
    main(sys.argv[1:])
