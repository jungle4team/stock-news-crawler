"""Local, read-only crawler dashboard. Run with .venv/bin/python monitor.py."""
import json
import logging
import re
import time
from datetime import date, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock

import psycopg
from psycopg.rows import dict_row

from disclosure.daily import DOCUMENT_LIMIT
from macro.incremental import CODES
from macro.schedule import HOURS, LOG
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


def macro_run(path):
    """Read only structured results from the last scheduled run."""
    try:
        with path.open("rb") as log:
            log.seek(max(0, log.seek(0, 2) - 65536))
            tail = log.read().decode(errors="replace")
    except OSError:
        return None
    _, marker, latest = tail.rpartition("INFO Starting incremental update ")
    if not marker:
        return None
    start = re.match(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d", latest)
    if not start:
        return None
    results = {code: int(n) for code, n in re.findall(
        r"INFO (\w+) after=[\d-]+ inserted=(\d+)", latest)}
    for code in re.findall(r"ERROR (\w+) failed, will retry", latest):
        results[code] = None
    return dict(start=start.group(), results=results,
                finished=bool(re.search(r"INFO Finished inserted=\d+ failed=\d+", latest)))


def rules_alerts(now, root=ROOT):
    """Count one cooldown per publisher, even when thousands of URLs are waiting."""
    until = {}
    for name in ("history.log", "history-continuation.log"):
        try:
            with (root / "data" / name).open("rb") as log:
                log.seek(max(0, log.seek(0, 2) - 65536))
                lines = log.read().decode(errors="replace").splitlines()
        except OSError:
            continue
        for line in lines:
            if " retry in " not in line:
                continue
            match = re.fullmatch(r"(\S+) ([\w.-]+) rules \w+ ([\w ]+) retry in (\d+)", line)
            if not match:
                continue
            ts, publisher, reason, seconds = match.groups()
            try:
                expiry = datetime.fromisoformat(ts) + timedelta(seconds=int(seconds))
                if expiry > now:
                    until[publisher] = (expiry, label(reason, "pending"))
            except (TypeError, ValueError, OverflowError):
                continue
    return [f"{name} 수집 규칙 조회 · {reason} · {expiry:%H:%M} 이후 재시도"
            for name, (expiry, reason) in sorted(until.items())]


def collection_health(now, dart, macro):
    """Allow half an hour after the scheduled start for late login or wake."""
    warnings = []
    if dart.get("error"):
        warnings.append("공시 조회 실패")
    else:
        due = now.date() if (now.hour, now.minute) >= (1, 40) else now.date() - timedelta(days=1)
        if not dart["through"] or dart["through"] < due - timedelta(days=1) or dart["gaps"]:
            warnings.append("공시 목록 수집 지연 또는 날짜 누락")
        if "saved" not in dart:
            warnings.append("공시 원문 기록 없음")
        else:
            remaining = dart["total"] - dart["saved"] - dart["missing"]
            checked = dart["checked"]
            if remaining and dart["active"] and (not checked or now-checked > timedelta(minutes=15)):
                warnings.append("공시 원문 처리 15분 이상 정체")
            elif remaining and not dart["active"] and (not checked or checked.date() < due):
                warnings.append("공시 원문 예약 실행 확인 필요")
            elif remaining and dart.get("stopped") and not dart["active"]:
                warnings.append("공시 원문 작업 중단 · 실행 로그 확인 필요")
    run = macro.get("run")
    if macro.get("error"):
        warnings.append("거시경제지표 조회 실패")
    elif not run:
        warnings.append("거시경제지표 예약 로그 없음")
    else:
        start = datetime.fromisoformat(run["start"]).replace(tzinfo=now.tzinfo)
        due = max(now.replace(hour=h, minute=0, second=0, microsecond=0) - timedelta(days=n)
                  for h in HOURS for n in (0, 1)
                  if (n or (now.hour, now.minute) >= (h, 30)))
        if start < due:
            warnings.append("거시경제지표 예약 실행 지연")
        elif not run["finished"] and (now-start > timedelta(minutes=30) or
                                      (not macro["active"] and now-start > timedelta(minutes=2))):
            warnings.append("거시경제지표 작업 중단 확인 필요")
        elif run["finished"] and any(run["results"].get(code) is None for code in CODES):
            warnings.append("거시경제지표 일부 실패 또는 결과 누락")
    return warnings


def disclosure_status(rows):
    counts = rows("""
        SELECT count(*) AS total, min(receipt_date) AS first, max(receipt_date) AS last
        FROM disclosure.filings WHERE source='DART'""")[0]
    counts.update(rows("""
        SELECT count(*) AS days, max(receipt_date)-min(receipt_date)+1-count(*) AS gaps,
               max(receipt_date) AS through, max(completed_at) AS completed
        FROM disclosure.crawl_progress WHERE source='DART'""")[0])
    if rows("SELECT to_regclass('disclosure.documents') AS docs")[0]["docs"] is None:
        return counts
    counts.update(rows("""
        SELECT count(*) FILTER (WHERE status='saved') AS saved,
               count(*) FILTER (WHERE status='missing') AS missing,
               count(*) FILTER (WHERE status='retry') AS retry,
               count(*) FILTER (WHERE status='saved' AND checked_at >= now()-interval '24 hours') AS recent,
               max(checked_at) AS checked, sum(size_bytes)::bigint AS bytes
        FROM disclosure.documents WHERE source='DART'""")[0])
    counts["active"] = rows("""
        SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND granted
            AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND objsubid=1 AND (classid::bigint << 32 | objid::bigint)
                = hashtext('disclosure.documents')::bigint) AS active""")[0]["active"]
    counts["limit"] = DOCUMENT_LIMIT
    counts["pace"] = rows("""
        SELECT avg(n)::int AS pace FROM (
            SELECT count(*) AS n FROM disclosure.documents
            WHERE source='DART' AND status IN ('saved','missing')
              AND checked_at >= current_date-7 AND checked_at < current_date
            GROUP BY checked_at::date
        ) batches""")[0]["pace"]
    try:
        with (ROOT / "data/dart.log").open("rb") as log:
            log.seek(max(0, log.seek(0, 2) - 4096))
            last = log.read().decode(errors="replace").strip().splitlines()
            counts["stopped"] = bool(last and ("daily:" in last[-1] and
                not last[-1].endswith(("complete", "no batch due")) or "Error:" in last[-1]))
    except OSError:
        counts["stopped"] = False
    counts["latest"] = rows("""
        SELECT receipt_date,corp_name,report_name,coalesce(status,'pending') AS status
        FROM disclosure.filings LEFT JOIN disclosure.documents USING (source,filing_id)
        WHERE source='DART' ORDER BY receipt_date DESC,filing_id DESC LIMIT 10""")
    return counts


def macro_status(rows):
    series = rows("""
        SELECT DISTINCT ON (indicator_code) indicator_code, frequency, unit,
               actual_value::text AS value, upper_value::text AS upper_value,
               reference_date, status, collected_at, released_at, source,
               count(*) OVER w AS total,
               count(*) FILTER (WHERE status='unavailable') OVER w AS unavailable
        FROM macro.economic_indicators
        WINDOW w AS (PARTITION BY indicator_code)
        ORDER BY indicator_code,reference_date DESC""")
    by_code = {r["indicator_code"]: r for r in series}
    return dict(series=[by_code.get(code, dict(indicator_code=code, total=0, unavailable=0))
                        for code in CODES], run=macro_run(LOG))


def optional_status(db, query, rows):
    # A missing schema or a timeout must not abort the news snapshot.
    try:
        with db.transaction():
            return query(rows)
    except psycopg.errors.UndefinedTable:
        return {"error": "수집 테이블이 없습니다. 초기 적재 여부를 확인하세요."}
    except psycopg.Error as exc:
        logging.warning("%s failed (%s)", query.__name__, type(exc).__name__)
        return {"error": "조회 실패 · DB 권한과 쿼리 실행 시간을 확인하세요."}


def queue_metrics(rows, run_id):
    # next_try is always at or after discovery. It only gives a lower bound
    # on age for older items that lack first_seen_at.
    return rows("""
        WITH items AS (
            SELECT 'live' AS mode,publisher,first_seen_at,next_try,processed_at,
                   article_id IS NULL AND next_try IS NOT NULL AS pending,
                   status='saved' AND reused IS FALSE AS fresh,
                   reused IS TRUE AS duplicate,published_at
            FROM news.publisher_queue
            WHERE (article_id IS NULL AND next_try IS NOT NULL)
               OR processed_at >= now()-interval '1 hour'
            UNION ALL
            SELECT 'history',publisher,first_seen_at,next_try,processed_at,
                   status='pending',status='saved',status='existing',NULL
            FROM news.history_queue WHERE run_id=%s
              AND (status='pending' OR processed_at >= now()-interval '1 hour')
        )
        SELECT mode,publisher,count(*) FILTER(WHERE pending) AS waiting,
            count(*) FILTER(WHERE pending AND first_seen_at IS NULL) AS unknown,
            floor(extract(epoch FROM now()-min(coalesce(first_seen_at,next_try))
                FILTER(WHERE pending)))::bigint AS age,
            ceil(extract(epoch FROM max(next_try) FILTER(WHERE pending)-now()))::bigint AS deferred_until,
            count(*) FILTER(WHERE NOT pending) AS completed,
            count(*) FILTER(WHERE fresh) AS fresh,
            count(*) FILTER(WHERE duplicate) AS duplicates,
            count(*) FILTER(WHERE fresh AND first_seen_at IS NOT NULL) AS measured,
            percentile_disc(0.95) WITHIN GROUP (ORDER BY
                extract(epoch FROM processed_at-first_seen_at)::float8)
                FILTER(WHERE fresh AND first_seen_at IS NOT NULL) AS save_p95,
            percentile_disc(0.95) WITHIN GROUP (ORDER BY
                extract(epoch FROM first_seen_at-published_at)::float8)
                FILTER(WHERE fresh AND first_seen_at>=published_at) AS discovery_p95
        FROM items GROUP BY GROUPING SETS ((mode),(mode,publisher))
        ORDER BY waiting DESC,completed DESC,mode,publisher""", (run_id,))


def history_forecast(queues, window=3600):
    """Forecast only work already discovered. A cold outlet must stay visible."""
    if not isinstance(queues, list):
        return None
    pending = [r for r in queues if r["mode"] == "history" and r["publisher"] and r["waiting"]]
    for r in pending:
        if r["completed"] >= 16:
            seconds = r["waiting"] * window / r["completed"]
            r["eta_seconds"] = max(round(seconds), r.get("deferred_until") or 0)
    measured = [r for r in pending if "eta_seconds" in r]
    if not measured:
        return None
    slowest = max(measured, key=lambda r: r["eta_seconds"])
    return dict(seconds=slowest["eta_seconds"], publisher=slowest["publisher"],
                insufficient=len(pending)-len(measured))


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
        queues = optional_status(db, lambda query: queue_metrics(query, args[0]), rows)
        dart = optional_status(db, disclosure_status, rows)
        macro = optional_status(db, macro_status, rows)
        macro["active"] = 4 in locks
    alerts = collection_health(now, dart, macro)
    if run and not run["finished_at"]:
        alerts.extend(rules_alerts(now))
    forecast = history_forecast(queues)
    return dict(ts=now,forecast=forecast,queues=queues,dart=dart,macro=macro,alerts=alerts,run=run,live_lock=2 in locks,history_lock=3 in locks,
                live_age=log_age("body.log"),history_age=log_age("history.log","history-continuation.log"),
                articles=articles,series=series,errors=errors,live=live,history=history,lists=lists,flags=suspicious,
                checkpoints=checkpoints,daily=daily,duplicates=duplicates,metrics=metrics(args[0]))


def encode(value):
    if isinstance(value, date):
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
