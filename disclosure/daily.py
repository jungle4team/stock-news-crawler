"""One local launchd job for the fixed OpenDART backfill."""
import argparse
import os
import plistlib
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path

import requests

from disclosure.documents import ROOT, KST, StopDownload, api_key, run, year_before
from news.database import database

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


def finished(db):
    total, pending, missing = db.execute("""
        SELECT count(*), count(*) FILTER (WHERE d.status IS NULL OR d.status='retry'),
               count(*) FILTER (WHERE d.status='missing')
        FROM disclosure.filings f LEFT JOIN disclosure.documents d USING (source, filing_id)
        WHERE f.source='DART' AND receipt_date >= %s AND receipt_date < %s
    """, (year_before(END), END)).fetchone()
    print(datetime.now(KST), 'total', total, 'pending', pending, 'missing', missing)
    return total >= 275865 and pending == 0


def daily():
    now = datetime.now(KST)
    today = now.date().isoformat()
    # The first day is already covered by the one-off importer.
    if (now.date() <= END or (now.hour, now.minute) < (SCHEDULE['Hour'], SCHEDULE['Minute'])
            or (MARKER.exists() and MARKER.read_text().strip() == today)):
        print(now, 'daily: no batch due')
        return
    with database() as db, requests.Session() as session:
        try:
            run(db, session, END, 20000, api_key())
        except StopDownload as exc:
            print(datetime.now(KST), 'daily:', exc)
            if str(exc) == 'OpenDART 020':
                MARKER.write_text(today)
            return
        complete = finished(db)
    if complete:
        print(datetime.now(KST), 'daily: finished, disabling', TARGET, flush=True)
        subprocess.run(['launchctl', 'disable', TARGET], check=True)
        subprocess.run(['launchctl', 'bootout', TARGET], check=True)
    else:
        MARKER.write_text(today)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--install', action='store_true')
    if parser.parse_args().install:
        install()
    else:
        daily()
