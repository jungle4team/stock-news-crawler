"""Local, read-only crawler dashboard. Run with .venv/bin/python monitor.py."""
import json
import logging
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock

from psycopg.rows import dict_row
from news.database import database
from news.failures import label
from news.telemetry import metrics

ROOT = Path(__file__).resolve().parent
PORT = 8765
CACHE = {}
LOCK = Lock()


def log_age(*files):
    timestamps = []
    for name in files:
        try:
            timestamps.append((ROOT / "data" / name).stat().st_mtime)
        except OSError:
            pass
    return max(0, int(time.time()-max(timestamps))) if timestamps else None


def snapshot():
    with database() as db, db.transaction(), db.cursor(row_factory=dict_row) as cur:
        def rows(sql, params=None):
            cur.execute(sql, params)
            return cur.fetchall()

        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        cur.execute("SET LOCAL statement_timeout = '8s'")
        now = rows("SELECT now() AS ts")[0]["ts"]
        locks = {r["objid"] for r in rows("""
            SELECT objid FROM pg_locks WHERE locktype='advisory' AND classid=34278
            AND objsubid=2 AND granted AND database=(SELECT oid FROM pg_database
            WHERE datname=current_database())""")}
        runs = rows("""SELECT id, starts_at, ends_at, finished_at FROM news.history_runs
            ORDER BY (finished_at IS NULL) DESC,id DESC LIMIT 1""")
        run = runs[0] if runs else None
        args = (run["id"] if run else None,)
        articles = rows("""
            SELECT publisher,coalesce(collection_mode,'LEGACY') AS mode,count(*) AS n,
            max(crawled_at) AS latest,min(published_at) AS oldest,
            count(*) FILTER(WHERE crawled_at>=now()-interval '1 hour') AS hour,
            count(*) FILTER(WHERE category IS NULL) AS uncategorized
            FROM news.news_articles GROUP BY 1,2""")
        series = rows("""
            SELECT floor(extract(epoch FROM crawled_at)/300)::bigint AS slot,
            count(*) FILTER(WHERE collection_mode='REALTIME') AS rt,
            count(*) FILTER(WHERE collection_mode='BACKFILL') AS bf
            FROM news.news_articles WHERE crawled_at>=now()-interval '24 hours'
            AND collection_mode IN ('REALTIME','BACKFILL') GROUP BY 1 ORDER BY 1""")
        live = rows("""
            SELECT publisher,status,count(*) AS n,
            count(*) FILTER(WHERE article_id IS NULL AND next_try IS NOT NULL) AS pending,
            count(*) FILTER(WHERE article_id IS NULL AND next_try>now()) AS deferred,
            count(*) FILTER(WHERE article_id IS NULL AND next_try IS NOT NULL AND attempts>0) AS retry,
            count(*) FILTER(WHERE article_id IS NULL AND next_try IS NULL
                AND status IN ('request_error','blocked')) AS failed
            FROM news.publisher_queue GROUP BY 1,2""")
        history = rows("""
            SELECT publisher,status,count(*) AS n,
            count(*) FILTER(WHERE status='pending') AS pending,
            count(*) FILTER(WHERE status='pending' AND next_try>now()) AS deferred,
            count(*) FILTER(WHERE status='pending' AND attempts>0) AS retry,
            count(*) FILTER(WHERE status IN ('failed','blocked')) AS failed
            FROM news.history_queue WHERE run_id=%s GROUP BY 1,2""", args)
        errors = rows("""
            WITH issues AS (
                SELECT 'live' AS mode,publisher,status,error,next_try IS NULL AS final,
                       title,published_at::date AS day,listing_section AS hint
                FROM news.publisher_queue WHERE article_id IS NULL AND status IN ('request_error','blocked')
                UNION ALL
                SELECT 'history',publisher,status,error,status<>'pending',title,stamp::date,hint
                FROM news.history_queue WHERE run_id=%s AND (status IN ('failed','blocked')
                    OR (status='pending' AND attempts>0))
            )
            SELECT mode,publisher,status,error,final,count(*) AS n,count(l.path) AS lifetag
            FROM issues i LEFT JOIN news.fn_lifetag l ON i.publisher='파이낸셜뉴스'
                AND i.hint IS NULL AND i.day=l.day AND regexp_replace(trim(i.title),'[[:space:]]+',' ','g')=l.title
            GROUP BY 1,2,3,4,5""",args)
        for issue in errors:
            issue["reason"] = label(issue.pop("error"), issue["status"])
        lists = rows("""SELECT publisher,status,count(*) AS n FROM news.crawl_progress
            WHERE run_id=%s GROUP BY 1,2""", args)
        checkpoints = rows("""
            SELECT DISTINCT ON (publisher) publisher,day::text,kind,page,oldest,
                   next_try,attempts,pattern,last_url IS NOT NULL AS has_cursor
            FROM news.crawl_progress WHERE run_id=%s AND status='pending'
            ORDER BY publisher,next_try,id""", args)
        daily = rows("""
            SELECT publisher,published_at::date::text AS day,count(*) AS n
            FROM news.news_articles WHERE published_at >= DATE '2025-01-01'
             AND published_at < current_date+1 AND content IS NOT NULL
            GROUP BY 1,2""")
        duplicates = rows("""
            SELECT count(*)-count(DISTINCT content_url) AS extra
            FROM news.news_articles WHERE content_url IS NOT NULL""")[0]
        # Bound body scans even when the archive grows to millions of articles.
        suspicious = rows("""
            WITH sample AS MATERIALIZED (
              SELECT id,publisher,title,md5(content) AS fingerprint FROM
              (SELECT id,publisher,title,content FROM news.news_articles
               WHERE content IS NOT NULL ORDER BY id DESC LIMIT 2000) s
            )
            SELECT publisher,count(*) AS n,min(id) AS first_id,max(id) AS last_id
            FROM sample GROUP BY publisher,fingerprint HAVING count(DISTINCT title)>1
            ORDER BY n DESC,last_id DESC""")
    return dict(ts=now,run=run,live_lock=2 in locks,history_lock=3 in locks,
                live_age=log_age("body.log"),history_age=log_age("history.log","history-continuation.log"),
                articles=articles,series=series,errors=errors,live=live,history=history,lists=lists,flags=suspicious,
                checkpoints=checkpoints,daily=daily,duplicates=duplicates,metrics=metrics(args[0]))


def encode(value):
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(type(value))


def report():
    with LOCK:
        if time.monotonic() >= CACHE.get("expires", -1):
            data = json.dumps(snapshot(), ensure_ascii=False, default=encode).encode()
            CACHE.update(data=data, expires=time.monotonic()+15)
        return CACHE["data"]


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.headers.get("Host") not in {f"127.0.0.1:{PORT}", f"localhost:{PORT}"}:
            return self.send_error(403)
        if self.path == "/":
            mime, data = "text/html", (ROOT / "monitor.html").read_bytes()
        elif self.path == "/api/status":
            mime = "application/json"
            try:
                data = report()
            except Exception as exc:
                logging.error("Monitor query failed (%s)", type(exc).__name__)
                return self.send_error(503, "Snapshot unavailable")
        else:
            return self.send_error(404)
        self.send_response(200)
        self.send_header("Content-Type", mime+"; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'")
        self.end_headers()
        self.wfile.write(data)


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
