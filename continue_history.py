"""Resume the three-month job, then import the earlier verified archives once."""
from datetime import datetime, timedelta
from news.database import database
from news.history import KST, plans, work

# Verified using the actual list, metadata, section and body parsers.
VERIFIED = frozenset("""
연합뉴스TV 한국경제TV 시대신문 매일경제 더팩트 이투데이 이데일리 한국일보
파이낸셜뉴스 중앙일보 SBS 국민일보 강원일보 문화일보 뉴시스 한국경제 머니투데이
""".split())
START = datetime(2025, 1, 1, tzinfo=KST)


def archive_tasks(end):
    for name, kind, pattern, day in plans(START, end):
        if name in VERIFIED and kind in {"xml", "date", "index"}:
            yield name, kind, pattern, day


def ensure_archive(db, end):
    with db.transaction(), db.cursor() as cur:
        cur.execute("SELECT id,finished_at FROM news.history_runs WHERE starts_at=%s AND ends_at=%s",
                    (START, end))
        prior = cur.fetchone()
        if prior:
            return prior[0] if prior[1] is None else None
        tasks = list(archive_tasks(end))
        if {r[0] for r in tasks} != VERIFIED:
            raise RuntimeError("Archive plan incomplete")
        cur.execute("""INSERT INTO news.history_runs(starts_at,ends_at)
                       VALUES(%s,%s) RETURNING id""", (START, end))
        run = cur.fetchone()[0]
        cur.executemany("""INSERT INTO news.crawl_progress(run_id,publisher,kind,pattern,day)
                           VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                        [(run, *r) for r in tasks])
        return run


def main():
    with database() as db:
        print("Waiting for the current history worker", flush=True)
        db.execute("SELECT pg_advisory_lock(34278,3)")
        start, finished = db.execute(
            "SELECT starts_at,finished_at FROM news.history_runs WHERE id=1"
        ).fetchone()
        if finished is None:
            work(db, 1)
        end = start - timedelta(microseconds=1)
        if end > START:
            run = ensure_archive(db, end)
            if run is not None:
                work(db, run)
        print("History chain completed", flush=True)


if __name__ == "__main__":
    main()
