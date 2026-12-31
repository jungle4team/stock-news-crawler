"""Container-only entry point. Importing or checking the image never starts collection."""
import logging
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
from logging.handlers import RotatingFileHandler

from news.database import database

DATA = Path("/srv/jay/data")
JOBS = {
    "news": ("body.log", "crawler.py", "--pending-only", "--no-browser"),
    "history": ("history-continuation.log", "continue_history.py"),
    "dart-live": ("dart-live.log", "-m", "disclosure.intraday"),
    "dart-daily": ("dart.log", "-m", "disclosure.daily"),
    "macro": ("macro.log", "-m", "macro.incremental"),
}


def secret(name):
    value = (Path("/run/secrets") / name).read_text().strip()
    if not value or "\n" in value:
        raise SystemExit(f"missing or invalid secret: {name}")
    return value


def check():
    from news import telemetry
    if os.getuid() != 17001 or not os.access(DATA, os.W_OK):
        raise SystemExit("expected non-root worker and writable data volume")
    with database() as db:
        with db.transaction():
            db.execute("SET TRANSACTION READ ONLY")
            if db.execute("SELECT current_user").fetchone() != ("jay_crawler",):
                raise SystemExit("unexpected DB role")
            db.execute("SELECT input FROM pipeline.document_versions LIMIT 0")
            db.execute("SELECT archive_request_mode FROM disclosure.filings LIMIT 0")
            db.execute("SELECT day FROM disclosure.api_usage LIMIT 0")
            db.execute("SELECT collected_at FROM pipeline.snapshots LIMIT 0")
            pending = db.execute("""SELECT processing_mode,count(*),min(created_at)
                FROM pipeline.outbox WHERE published_at IS NULL GROUP BY 1""").fetchall()
            print("Outbox pending (mode, count, oldest):", pending)
            print("News history checkpoint #1:", db.execute(
                "SELECT starts_at, ends_at, finished_at FROM news.history_runs WHERE id=1"
            ).fetchone())
    telemetry._connection().close()
    print("Database and telemetry checks passed. No collection started.")


def dashboard(serve=True):
    import monitor
    monitor.LOG = DATA / "macro.log"
    if not serve:
        with database() as db:
            if db.execute("""SELECT current_user, current_setting('transaction_read_only'),
                    has_table_privilege('news.news_articles','INSERT, UPDATE, DELETE')"""
                    ).fetchone() != ("jay_monitor", "on", False):
                raise SystemExit("expected read-only dashboard role")
        report = monitor.snapshot()
        for key in ("dart", "macro", "queues"):
            if isinstance(report[key], dict) and report[key].get("error"):
                raise SystemExit(f"dashboard query failed: {key}")
        if not report["metrics"]["available"]:
            raise SystemExit("dashboard cannot read SQLite telemetry")
        print("Read-only dashboard database and SQLite telemetry checks passed.")
        return
    # Compose publishes this container port on the host's loopback only.
    monitor.ThreadingHTTPServer(("0.0.0.0", monitor.PORT), monitor.Handler).serve_forever()


def logged(job):
    # Keep the bounded local files expected by monitor.py as well as systemd output.
    filename, *args = JOBS[job]
    handler = RotatingFileHandler(DATA / filename, maxBytes=5 * 1024**2, backupCount=2)
    log = logging.getLogger("job")
    log.setLevel(logging.INFO)
    log.addHandler(handler)
    with subprocess.Popen([sys.executable, "-u", *args], stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True, errors="replace") as proc:
        def forward(sig, frame):
            proc.send_signal(sig)
        signal.signal(signal.SIGTERM, forward)
        signal.signal(signal.SIGINT, forward)
        for line in proc.stdout:
            if "DART_API_KEY" in os.environ:
                line = line.replace(os.environ["DART_API_KEY"], "[redacted]")
            log.info("%s", line.rstrip("\n"))
            print(line, end="")
        return proc.wait()


def main():
    job, = sys.argv[1:]
    active = job in JOBS or job in {"monitor", "publisher"}
    if active and os.environ.get("JAY_ACTIVATE") != job:
        raise SystemExit("explicit per-job activation required")
    os.environ["NEWS_DATABASE_URL"] = secret("connection")
    if job == "check":
        return check()
    if job == "check-reader":
        return dashboard(False)
    if job == "smoke":
        os.execv(sys.executable, [sys.executable, "-m", "deploy.ec2.smoke"])
    if job == "monitor":
        return dashboard()
    if job == "publisher":
        if not os.getenv("KAFKA_BOOTSTRAP_SERVERS", "").strip():
            raise SystemExit("Kafka configuration required")
        os.execv(sys.executable, [sys.executable, "-u", "-m", "pipeline.publisher"])
    if job not in JOBS:
        raise SystemExit("unknown job")
    if job.startswith("dart-"):
        if shutil.disk_usage(DATA).free < 10 * 1024**3:
            raise SystemExit("less than 10 GiB available on DART disk")
        os.environ["DART_API_KEY"] = secret("dart_key")
    if job == "macro":
        from macro.incremental import CODES
        with database() as db:
            present = db.execute("SELECT DISTINCT indicator_code FROM macro.economic_indicators")
            if set(CODES) - {row[0] for row in present}:
                raise SystemExit("missing baseline for incremental macro job")
    if job == "history":
        with database() as db:
            if not db.execute("SELECT 1 FROM news.history_runs WHERE id=1").fetchone():
                raise SystemExit("missing history checkpoint #1")
    return logged(job)


if __name__ == "__main__":
    raise SystemExit(main())
