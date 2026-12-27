"""Install the local publisher agent for the current user."""
import os
import plistlib
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
AGENTS = Path.home() / "Library" / "LaunchAgents"
DOMAIN = f"gui/{os.getuid()}"
JOBS = [("body", "--pending-only", 2)]


def install():
    AGENTS.mkdir(exist_ok=True)
    logs = ROOT / "data"
    logs.mkdir(exist_ok=True)
    for name, flag, offset in JOBS:
        label = f"kr.jay.stock-news.{name}"
        path = AGENTS / f"{label}.plist"
        log = str(logs / f"{name}.log")
        spec = {
            "Label": label,
            "ProgramArguments": [sys.executable, "-u", str(ROOT / "crawler.py"), flag],
            "StartCalendarInterval": [{"Minute": i} for i in range(offset, 60, 5)],
            "RunAtLoad": True,
            "StandardOutPath": log,
            "StandardErrorPath": log,
            "ProcessType": "Background",
        }
        with path.open("xb") as handle:
            plistlib.dump(spec, handle)
        subprocess.run(["plutil", "-lint", str(path)], check=True)
        subprocess.run(["launchctl", "bootstrap", DOMAIN, str(path)], check=True)
        print("registered", label)


if __name__ == "__main__":
    install()
