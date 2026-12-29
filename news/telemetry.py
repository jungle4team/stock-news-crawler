"""Best effort, local measurements. No URLs, article text or headers stored."""
import logging
import sqlite3
import threading
import time
from pathlib import Path

DB = Path(__file__).resolve().parents[1] / "data" / "monitor.sqlite3"
_local = threading.local()


def _connection():
    if getattr(_local, "path", None) != DB:
        conn = sqlite3.connect(DB, timeout=0.4, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS counters(
                minute INT, publisher TEXT, mode TEXT, code INT, n INT, delay REAL,
                retry_until REAL, last REAL, PRIMARY KEY(minute,publisher,mode,code));
            CREATE TABLE IF NOT EXISTS starts(
                run INT, ts REAL, saved INT, waiting INT, lists INT);
        """)
        _local.conn, _local.path = conn, DB
    return _local.conn


def record(source, code, delay=0, retry=0):
    if not source:
        return
    try:
        now = time.time()
        minute = int(now // 60)
        conn = _connection()
        if getattr(_local, "day", None) != minute // 1440:
            conn.execute("DELETE FROM counters WHERE minute < ?", (minute-2880,))
            _local.day = minute // 1440
        conn.execute("""INSERT INTO counters VALUES(?,?,?,?,1,?,?,?)
            ON CONFLICT(minute,publisher,mode,code) DO UPDATE SET n=n+1,
            delay=excluded.delay,retry_until=max(retry_until,excluded.retry_until),last=excluded.last""",
            (minute, *source, code, delay, now + retry if retry else 0, now))
    except (sqlite3.Error, OSError, OverflowError):
        logging.warning("Monitor counter skipped", exc_info=True)


def checkpoint(run, saved, waiting, lists):
    try:
        _connection().execute("INSERT INTO starts VALUES(?,?,?,?,?)",
                              (run, time.time(), saved, waiting, lists))
    except (sqlite3.Error, OSError):
        logging.warning("Monitor checkpoint skipped", exc_info=True)


def metrics(run):
    result = {"available": False, "calls": [], "starts": []}
    if not DB.exists():
        return result
    try:
        from contextlib import closing
        with closing(sqlite3.connect(DB.as_uri()+"?mode=ro", uri=True, timeout=0.5)) as db:
            db.row_factory = sqlite3.Row
            minute = int(time.time() // 60)
            result["calls"] = [dict(r) for r in db.execute("""
                SELECT publisher,mode,sum(CASE WHEN code>=0 THEN n ELSE 0 END) calls,
                sum(CASE WHEN code=429 THEN n ELSE 0 END) limited,
                sum(CASE WHEN code=404 THEN n ELSE 0 END) missing,
                sum(CASE WHEN code=403 THEN n ELSE 0 END) forbidden,
                sum(CASE WHEN code=503 THEN n ELSE 0 END) unavailable,
                sum(CASE WHEN code=0 THEN n ELSE 0 END) network,
                sum(CASE WHEN code=-1 THEN n ELSE 0 END) reused,
                max(delay) delay,max(retry_until) retry_until,max(last) last
                FROM counters WHERE minute BETWEEN ? AND ? GROUP BY publisher,mode
                ORDER BY limited DESC,forbidden+unavailable DESC,calls DESC
            """, (minute-59, minute))]
            result["starts"] = [dict(r) for r in db.execute(
                "SELECT * FROM starts WHERE run=? ORDER BY ts DESC LIMIT 5", (run,))]
            result["available"] = True
    except sqlite3.Error:
        pass
    return result
