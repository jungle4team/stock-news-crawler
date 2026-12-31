"""Install an independent macOS LaunchAgent for the eight-source import."""
from importlib.metadata import version
import os
from pathlib import Path
import plistlib
import shutil
import subprocess
import sys
import venv

ROOT = Path(__file__).resolve().parents[1]
LABEL = "kr.jay.stock-news.macro"
HOURS = (9, 13)
LIBRARY = Path.home() / "Library"
APP = LIBRARY / "Application Support" / LABEL
PYTHON = APP / "venv" / "bin" / "python"
LOG = LIBRARY / "Logs" / f"{LABEL}.log"


def specification():
    return {
        "Label": LABEL,
        "ProgramArguments": [str(PYTHON), "-u", "-m", "macro.incremental"],
        "WorkingDirectory": str(APP),
        "StartCalendarInterval": [{"Hour": h, "Minute": 0} for h in HOURS],
        "EnvironmentVariables": {"TZ": "Asia/Seoul", "PYTHONNOUSERSITE": "1"},
        "ProcessType": "Background",
        "StandardOutPath": str(LOG),
        "StandardErrorPath": str(LOG),
    }


def deploy():
    # launchd cannot open a Desktop project or its logs in some macOS sessions.
    # Deploy only the importer and its DB connector. Never copy .env or data/.
    APP.mkdir(mode=0o700, parents=True, exist_ok=True)
    LOG.parent.mkdir(parents=True, exist_ok=True)
    if not PYTHON.exists():
        venv.EnvBuilder(symlinks=True).create(APP / "venv")
    packages = ["requests", "lxml", "psycopg", "psycopg-binary", "pypdfium2"]
    subprocess.run([sys.executable, "-m", "pip", "--python", str(PYTHON),
                    "install", "--disable-pip-version-check", "--only-binary=:all:",
                    *(f"{p}=={version(p)}" for p in packages)], check=True)
    for name in ("macro/__init__.py", "macro/http.py", "macro/incremental.py",
                 "macro/sources.py", "macro/rules.py", "macro/storage.py",
                 "macro/publication.py", "macro/releases.py",
                 "macro/release_events.csv", "news/__init__.py", "news/database.py"):
        target = APP / name
        target.parent.mkdir(exist_ok=True)
        temp = target.with_suffix(".tmp")
        shutil.copyfile(ROOT / name, temp)
        temp.replace(target)
    subprocess.run([str(PYTHON), "-c", "import macro.incremental, pypdfium2"],
                   cwd=APP, check=True)


def install():
    domain = f"gui/{os.getuid()}"
    path = LIBRARY / "LaunchAgents" / f"{LABEL}.plist"
    path.parent.mkdir(parents=True, exist_ok=True)
    spec = specification()
    if path.exists() and plistlib.loads(path.read_bytes()) != spec:
        raise SystemExit(f"Existing LaunchAgent has different settings: {path}")
    deploy()
    if not path.exists():
        with path.open("xb") as out:
            plistlib.dump(spec, out)
    subprocess.run(["plutil", "-lint", str(path)], check=True)
    if subprocess.run(["launchctl", "print", f"{domain}/{LABEL}"], capture_output=True).returncode:
        subprocess.run(["launchctl", "bootstrap", domain, str(path)], check=True)
    print(f"{domain}/{LABEL} registered for 09:00 and 13:00 (Mac local time)")


if __name__ == "__main__":
    install()
