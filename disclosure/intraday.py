"""Poll today's DART list without marking a partial day as complete."""
import argparse
import os
import re
import time
from datetime import datetime, timedelta

import psycopg
import requests

from disclosure import documents
from disclosure.__main__ import HERE, api_key, fetch, save_filings
from disclosure.budget import Exhausted, KST, Metered
from news.database import database
from pipeline.storage import StorageUnavailable


def discover(db, session, key, today):
    stamp = today.strftime('%Y%m%d')
    seen = set()
    page, last = 1, None
    while last is None or page <= last:
        result = fetch(session, key, stamp, page, newest=True)
        if result['status'] == '013':
            break
        if int(result['page_no']) != page or int(result['total_page']) < 1:
            raise RuntimeError('bad DART page')
        # Bound this pass by the initial page count. A moving list is reread
        # from page one next time. Never use the partial count for crawl_progress.
        last = min(last or int(result['total_page']), int(result['total_page']))
        rows = []
        for row in result['list']:
            number = row['rcept_no']
            if not re.fullmatch('[0-9]{14}', number) or row['rcept_dt'] != stamp:
                raise RuntimeError('bad DART receipt')
            if number not in seen:
                seen.add(number)
                rows.append(row)
        if rows:
            with db.transaction():
                save_filings(db, today, rows, realtime=True)
        page += 1
    return len(seen)


def poll(db, session, key, today, limit):
    if not db.execute("SELECT pg_try_advisory_lock(hashtext('disclosure.intraday'))").fetchone()[0]:
        return
    try:
        meter = Metered(db, session, live=True)
        started = time.monotonic()
        listing_error = None
        try:
            seen = discover(db, meter, key, today)
        except Exhausted:
            raise
        except (RuntimeError, ValueError, KeyError, TypeError) as exc:
            # A listing failure must not starve previously reserved archives.
            print('intraday: listing failed', type(exc).__name__, flush=True)
            listing_error = exc
            seen = None
        counts = documents.run(db, meter, today + timedelta(days=1), limit, key,
                               live_only=True, start=None)
        print('intraday', today, 'seen', seen, 'calls', meter.calls, 'seconds',
              round(time.monotonic() - started, 3), counts, flush=True)
        if listing_error is not None:
            raise documents.StopDownload('incomplete listing') from listing_error
        return counts, meter.calls
    finally:
        db.execute("SELECT pg_advisory_unlock(hashtext('disclosure.intraday'))")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--interval', type=int, default=int(os.getenv('DART_POLL_SECONDS', '300')))
    parser.add_argument('--limit', type=int, default=200)
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args()
    if args.interval < 60 or args.limit < 1:
        parser.error('interval must be at least 60 seconds and limit must be positive')
    key = api_key()
    with database() as db:
        for name in ('schema.sql', 'documents.sql'):
            db.execute((HERE / name).read_text())
    with requests.Session() as session:
        while True:
            try:
                with database() as db:
                    poll(db, session, key, datetime.now(KST).date(), args.limit)
            except (Exhausted, documents.StopDownload, StorageUnavailable, psycopg.OperationalError) as exc:
                print('intraday: paused', type(exc).__name__, flush=True)
                if args.once:
                    raise SystemExit(1) from None
            if args.once:
                return
            time.sleep(args.interval)


if __name__ == '__main__':
    main()
