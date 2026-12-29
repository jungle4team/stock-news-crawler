"""Offline benchmark. Run as a module from a checkout with the disposable PG tests."""
import json
import os
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, redirect_stdout
from datetime import timedelta
from io import StringIO
from types import SimpleNamespace
from unittest.mock import patch

from news import bodies, history
from news.direct import store_article
from tests.test_recovery_local import RecoveryTests, STAMP, DAY, database

SCALE = 200
SITES = [f"site{i:02}" for i in range(29)]
HEAVY, SLOW = SITES[-1], SITES[12]
CLOCK = SimpleNamespace(monotonic=lambda: time.monotonic()*SCALE, time=time.time,
                        sleep=lambda s: time.sleep(s/SCALE))


def fixture(run):
    maps, pages, expected = {}, {}, set()
    for name in SITES:
        root = f"https://{name}.invalid/{run}"
        entries = []
        for i in range(640 if name == HEAVY else 64):
            url = f"{root}/{i:04}"
            # 25% outside with a trustworthy date, 12.5% outside with only lastmod.
            stamp = [STAMP-2*DAY, STAMP+2*DAY, STAMP-2*DAY, STAMP-DAY,
                     STAMP+DAY, STAMP, STAMP, STAMP][i % 8]
            when = stamp.isoformat()
            tag = (f'<news:news><news:publication_date>{when}</news:publication_date></news:news>'
                   if not os.getenv("NO_DATES") and i % 8 in (0, 1, 3, 4) else '<lastmod>2020-01-01</lastmod>')
            entries.append(f'<url><loc>{url}</loc>{tag}</url>')
            pages[url] = (f'<html><head><meta property="og:title" content="fixture">'
                          f'<meta property="article:published_time" content="{when}"></head></html>').encode()
            if STAMP-DAY <= stamp <= STAMP+DAY:
                expected.add(url)
        maps[f'{root}/map'] = ('<urlset xmlns:news="http://www.google.com/schemas/sitemap-news/0.9">'
                              + ''.join(entries) + '</urlset>').encode()
    return maps, pages, expected


def trial(db):
    run = db.execute("""INSERT INTO news.history_runs(starts_at,ends_at)
        VALUES (%s,%s) RETURNING id""", (STAMP-DAY, STAMP+DAY)).fetchone()[0]
    maps, pages, expected = fixture(run)
    with db.cursor() as cur:
        cur.executemany("""INSERT INTO news.crawl_progress(run_id,publisher,kind,pattern,day)
            VALUES (%s,%s,'xml',%s,%s)""", [(run,n,f'/{run}/map',STAMP.date()) for n in SITES])
    history._RULES.clear()
    getattr(history, "_NEXT_REQUEST", {}).clear()
    spans, pauses, requests = [], [], Counter()
    errors = []
    active = set()
    lock = threading.Lock()
    done = threading.Event()
    original_worker = history.worker

    def get(session, url, **kwargs):
        name = url.split('/')[2].split('.')[0]
        requests[name] += 1
        time.sleep(0.024 if name == SLOW else 0.001)
        if url.endswith('/robots.txt'):
            content = b'User-agent: *\nAllow: /'
        elif url in maps:
            content = maps[url]
        else:
            content = pages[url]
        return SimpleNamespace(content=content, status_code=200, is_redirect=False, headers={})

    def worker(name, *args, **kwargs):
        t = time.perf_counter()
        with lock:
            if name in active:
                errors.append('concurrent publisher')
            active.add(name)
        try:
            return original_worker(name, *args, **kwargs)
        except Exception as exc:
            errors.append(str(exc))
            raise
        finally:
            with lock:
                active.remove(name)
                spans.append((t, time.perf_counter()))

    def foreground():
        with database() as live_db:
            for burst in range(3):
                if done.wait(0.55):
                    raise AssertionError('benchmark ended before live probe')
                live_db.execute('SELECT pg_advisory_lock(34278,2)')
                begin = time.perf_counter()
                try:
                    for i in range(40):
                        url = f'https://live.invalid/{run}/{burst}/{i}'
                        live_db.execute("""INSERT INTO news.publisher_queue
                            (publisher,url,title,title_key,published_at) VALUES ('live',%s,'a','a',%s)""",
                                        (url, STAMP))
                        time.sleep(0.002)
                        store_article(live_db, 'live', url, 'a', STAMP, 'fixture body', 'IT')
                finally:
                    live_db.execute('SELECT pg_advisory_unlock(34278,2)')
                    pauses.append((begin, time.perf_counter()))
    with ExitStack() as ctx:
        for obj, attr, value in [(history,'FEEDS',{n:(n+'.invalid',) for n in SITES}),
                                 (history,'worker',worker), (history,'time',CLOCK),
                                 (bodies,'time',CLOCK), (bodies.requests.Session,'get',get)]:
            ctx.enter_context(patch.object(obj, attr, value))
        with ThreadPoolExecutor(1) as probes, redirect_stdout(StringIO()):
            started_at = db.execute("SELECT clock_timestamp()").fetchone()[0]
            start = time.perf_counter()
            probe = probes.submit(foreground)
            try:
                history.work(db, run)
            finally:
                finish = time.perf_counter()
                done.set()
            probe.result()

    actual = [r[0] for r in db.execute("""SELECT external_id FROM news.news_articles
        WHERE raw_data->>'history_run'=%s""", (str(run),))]
    if errors or Counter(actual) != Counter(expected):
        raise AssertionError((errors, len(actual), len(expected), list(expected-set(actual))[:2]))
    live_p95 = db.execute("""SELECT percentile_disc(.95) WITHIN GROUP
        (ORDER BY extract(epoch FROM processed_at-first_seen_at)*1000)
        FROM news.publisher_queue WHERE url LIKE %s""", (f'https://live.invalid/{run}/%',)).fetchone()[0]
    # Use the midpoint of each queue's completed timestamps as the observed
    # rate window. Include the wait before its first dispatch.
    estimates = {}
    for name, times in db.execute("""SELECT publisher,array_agg(processed_at ORDER BY processed_at)
            FROM news.history_queue WHERE run_id=%s GROUP BY publisher""", (run,)):
        half = len(times)//2
        cutoff = (times[half-1]-started_at).total_seconds()
        predicted = cutoff + (len(times)-half)*cutoff/half
        estimates[name] = [round(predicted, 4),round((times[-1]-started_at).total_seconds(),4)]
    last = max(estimates,key=lambda n:estimates[n][1])
    end_time = estimates[last][1]
    elapsed = finish-start
    pause = sum(b-a for a,b in pauses)
    busy = sum(b-a-sum(max(0,min(b,y)-max(a,x)) for x,y in pauses) for a,b in spans)
    result = dict(seconds=elapsed, last=last, last_s=end_time, live_s=pause,
                  idle_slot_s=12*(elapsed-pause)-busy, live_p95_ms=float(live_p95),
                  http=sum(requests.values()), saved=len(actual),
                  http_per_saved=sum(requests.values())/len(actual), mismatches=0)
    result['estimates'] = estimates
    return {key:round(v,4) if isinstance(v,float) else v for key,v in result.items()}


if __name__ == '__main__':
    try:
        RecoveryTests.setUpClass()
        with database() as db:
            for _ in range(3):
                print(json.dumps(trial(db)),flush=True)
    finally:
        RecoveryTests.doClassCleanups()
