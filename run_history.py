"""Start the initialized finite job under the logged-in macOS user."""
import os
import plistlib
import subprocess
import sys
from pathlib import Path


def start():
    root=Path(__file__).resolve().parent
    label="kr.jay.stock-news.history"
    domain=f"gui/{os.getuid()}"
    if subprocess.run(["launchctl","print",domain+"/"+label],capture_output=True).returncode==0:
        raise SystemExit("Already registered. Inspect launchctl print "+domain+"/"+label)
    log=str(root/"data"/"history.log")
    path=root/"data"/(label+".plist")
    path.parent.mkdir(exist_ok=True)
    with path.open("wb") as stream:
        plistlib.dump(dict(Label=label,ProgramArguments=[sys.executable,"-u",str(root/"history.py")],
            WorkingDirectory=str(root),RunAtLoad=True,ProcessType="Background",
            StandardOutPath=log,StandardErrorPath=log),stream)
    subprocess.run(["plutil","-lint",str(path)],check=True)
    subprocess.run(["launchctl","bootstrap",domain,str(path)],check=True)


if __name__=="__main__":
    start()
