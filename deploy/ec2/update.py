"""Update an already commissioned collector. Never provision, migrate or enable jobs here."""
import fcntl
import hashlib
import json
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
HOST_LABEL = "io.jay.host-sha256"
BOOT_LABEL = "io.jay.bootstrap-sha256"
REPOSITORY = re.compile(
    r"[0-9]{12}\.dkr\.ecr\.([a-z]{2}(?:-[a-z0-9]+)+-[0-9]+)\.amazonaws\.com/"
    r"[a-z0-9]+(?:[._/-][a-z0-9]+)*"
)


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
    if host_digest(installed) != host_digest(build):
        raise ValueError("host or SQL change requires a maintenance deployment")
    return build


def host_digest(base):
    """Fingerprint every schema and host-side deployment file, not changing app code."""
    paths = {p.relative_to(base) for part in ("news", "pipeline", "disclosure", "macro")
             for p in (base / part).rglob("*.sql")}
    paths.update(p.relative_to(base) for p in base.glob("*.sql"))
    paths.update(p.relative_to(base) for p in (base / "deploy/ec2").iterdir()
                 if p.is_file() and p.suffix in {".yaml", ".conf", ".timer", ".service", ".sh", ".sql"})
    paths.update(map(Path, ("deploy/ec2/update.py", "deploy/ec2/release.py", "deploy/ec2/archive.py")))
    digest = hashlib.sha256()
    for path in sorted(paths):
        digest.update(path.as_posix().encode() + b"\0")
        digest.update(hashlib.sha256((base / path).read_bytes()).digest())
    return digest.hexdigest()


def validate_image(ref, revision, installed, bootstrap=None):
    labels = json.loads(run("docker", "image", "inspect", "--format", "{{json .Config.Labels}}",
                            ref, capture=True))
    if not labels or labels.get(LABEL) != revision:
        raise ValueError("ECR image has a different revision")
    if labels.get(HOST_LABEL) != host_digest(installed):
        raise ValueError("host or SQL change requires a maintenance deployment")
    if bootstrap is not None and labels.get(BOOT_LABEL) != bootstrap:
        raise ValueError("initial archive does not match the image")


def pull(repo, revision, digest, bootstrap=None):
    match = REPOSITORY.fullmatch(repo)
    if not match or not re.fullmatch("[0-9a-f]{40}", revision) or not re.fullmatch("sha256:[0-9a-f]{64}", digest):
        raise ValueError("invalid ECR repository, revision or digest")
    ref = f"{repo}@{digest}"
    with tempfile.TemporaryDirectory() as auth:
        client = ["docker", "--config", auth]
        password = subprocess.run(["aws", "ecr", "get-login-password", "--region", match[1]],
                                  check=True, stdout=subprocess.PIPE).stdout
        subprocess.run([*client, "login", "--username", "AWS", "--password-stdin", repo.split("/")[0]],
                       check=True, input=password)
        run(*client, "image", "pull", ref)
    validate_image(ref, revision, HERE.parents[1], bootstrap)
    return ref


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
    revision = revision_file.read_text().strip()
    if not re.fullmatch("[0-9a-f]{40}", revision):
        raise SystemExit("Invalid installed REVISION")
    with open("/run/lock/jay-collector-control.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if len(args) == 3 and args[0] == "--bootstrap":
            if (HERE / "private").exists():
                raise SystemExit("Refusing to replace an existing installation")
            repo, _, digest = args[1].partition("@")
            if not re.fullmatch("[0-9a-f]{64}", args[2]):
                raise SystemExit("Invalid bootstrap archive checksum")
            ref = pull(repo, revision, digest, args[2])
            run("docker", "image", "tag", ref, LIVE)
            return
        if (HERE / "private/verified").read_bytes() != revision_file.read_bytes():
            raise SystemExit("First restore must be verified before CD")
        if args == ["--rollback"]:
            return switch(PREVIOUS)
        if len(args) != 2:
            raise SystemExit("Expected commit SHA and ECR digest")
        # SSM cannot change the registry, repository, command or image tag.
        repo = (HERE / "private/ecr-repository").read_text().strip()
        switch(pull(repo, args[0], args[1]))


if __name__ == "__main__":
    main(sys.argv[1:])
