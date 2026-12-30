"""Update completed filing dates, then resume the OpenDART archive."""
import argparse
import os
import plistlib
import subprocess
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

import requests

from disclosure.documents import ROOT, KST, StopDownload, api_key, run, year_before
from disclosure.__main__ import collect_day, save_day
from news.database import database
from disclosure.budget import Metered, Exhausted

LABEL = 'kr.jay.stock-news.dart-20261228'
DOMAIN = f'gui/{os.getuid()}'
TARGET = f'{DOMAIN}/{LABEL}'
END = date(2026, 12, 28)
SCHEDULE = {'Hour': 1, 'Minute': 10}
MARKER = ROOT / 'data' / (LABEL + '.last')


def install():
    path = Path.home() / 'Library' / 'LaunchAgents' / (LABEL + '.plist')
    path.parent.mkdir(exist_ok=True)
    MARKER.parent.mkdir(exist_ok=True)
    log = str(ROOT / 'data' / 'dart.log')
    spec = dict(Label=LABEL, ProgramArguments=[sys.executable, '-u', '-m', 'disclosure.daily'],
                WorkingDirectory=str(ROOT), ProcessType='Background', RunAtLoad=True,
                StartCalendarInterval=SCHEDULE, StandardOutPath=log, StandardErrorPath=log)
    with path.open('xb') as file:
        plistlib.dump(spec, file)
    subprocess.run(['plutil', '-lint', str(path)], check=True)
    subprocess.run(['launchctl', 'bootstrap', DOMAIN, str(path)], check=True)


START = year_before(END)
DOCUMENT_LIMIT = 8000  # HTTP attempts are limited separately by the shared meter.


def refresh_list(db, session, end, key):
    # A completed date with zero filings is also a valid checkpoint.
    done = {row[0] for row in db.execute("""
        SELECT p.receipt_date FROM disclosure.crawl_progress p
        LEFT JOIN disclosure.filings f USING (source, receipt_date)
        WHERE p.source='DART' AND p.receipt_date >= %s AND p.receipt_date < %s
        GROUP BY p.receipt_date,p.total_count HAVING count(f.filing_id)=p.total_count
    """, (START, end))}
    for offset in range((end - START).days):
        day = START + timedelta(days=offset)
        if day not in done or day == end - timedelta(days=1):
            filings = collect_day(session, key, day)
            save_day(db, day, filings)
            print(datetime.now(KST), 'filings', day, len(filings), flush=True)


def daily():
    now = datetime.now(KST)
    today = now.date().isoformat()
    if (now.date() <= END or (now.hour, now.minute) < (SCHEDULE['Hour'], SCHEDULE['Minute'])
            or (MARKER.exists() and MARKER.read_text().strip() == today)):
        print(now, 'daily: no batch due')
        return
    with database() as db, requests.Session() as session:
        if not db.execute("SELECT pg_try_advisory_lock(hashtext('disclosure.daily'))").fetchone()[0]:
            return
        key = api_key()
        db.execute((ROOT / 'disclosure' / 'schema.sql').read_text())
        session = Metered(db, session)
        MARKER.parent.mkdir(parents=True, exist_ok=True)
        try:
            refresh_list(db, session, now.date(), key)
            run(db, session, now.date(), DOCUMENT_LIMIT, key, start=START,
                prioritize_from=END)
        except (StopDownload, RuntimeError) as exc:
            print(datetime.now(KST), 'daily:', exc, flush=True)
            if isinstance(exc, Exhausted) or str(exc) in ('OpenDART 020', 'OpenDART 오류 코드 020'):
                MARKER.write_text(today)
            raise SystemExit(1) from None
        MARKER.write_text(today)
        print(datetime.now(KST), 'daily: complete', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--install', action='store_true')
    if parser.parse_args().install:
        install()
    else:
        daily()
