"""Download original OpenDART archives for a completed year of filing metadata."""
import argparse
import hashlib
import io
import re
import shutil
import time
import zipfile
import zlib
from datetime import date, datetime
from zoneinfo import ZoneInfo

import requests

from disclosure.__main__ import HERE, api_key, year_before
from news.database import database

ROOT = HERE.parent
URL = 'https://opendart.fss.or.kr/api/document.xml'
KST = ZoneInfo('Asia/Seoul')


class StopDownload(Exception):
    pass


def validate(data, number):
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        if not any(f.filename.lower() == number + '.xml' and f.file_size > 0
                   for f in archive.infolist()):
            raise zipfile.BadZipFile('missing primary file')
        if archive.testzip() is not None:
            raise zipfile.BadZipFile('invalid CRC')


def download(session, key, number, path):
    if path.exists():
        data = path.read_bytes()
        validate(data, number)
        return data, None
    error = 'network'
    for delay in (0.25, 3, 10):
        time.sleep(delay)
        try:
            with session.get(URL, params={'crtfc_key': key, 'rcept_no': number},
                             timeout=(8, 90)) as response:
                if response.status_code == 429:
                    raise StopDownload('HTTP 429')
                if response.status_code >= 500:
                    error = str(response.status_code)
                    continue
                if response.status_code != 200:
                    raise StopDownload(f'HTTP {response.status_code}')
                data = response.content
        except requests.RequestException:
            error = 'network'
            continue
        if not data.startswith(b'PK'):
            match = re.search(rb'<status>\s*(\d{3})\s*</status>', data[:4096])
            error = match[1].decode() if match else 'unexpected_response'
            if error in ('013', '014'):
                return None, error
            if error not in ('800', '900', 'unexpected_response'):
                raise StopDownload('OpenDART ' + error)
            continue
        try:
            validate(data, number)
        except (zipfile.BadZipFile, zlib.error, EOFError):
            error = 'bad_zip'
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_suffix('.part')
        temp.write_bytes(data)
        temp.replace(path)
        return data, None
    return None, error


def save(db, number, path, data, error):
    status = 'saved' if data else ('missing' if error in ('013', '014') else 'retry')
    db.execute("""
        INSERT INTO disclosure.documents
            (source, filing_id, status, file_path, size_bytes, sha256, error_code)
        VALUES ('DART', %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source, filing_id) DO UPDATE SET
            status=excluded.status, file_path=excluded.file_path,
            size_bytes=excluded.size_bytes, sha256=excluded.sha256,
            error_code=excluded.error_code, checked_at=now()
    """, (number, status, str(path.relative_to(ROOT)) if data else None,
          len(data) if data else None, hashlib.sha256(data).hexdigest() if data else None, error))
    return status


def run(db, session, end, limit, key, *, start=None, prioritize_from=None):
    if not db.execute("SELECT pg_try_advisory_lock(hashtext('disclosure.documents'))").fetchone()[0]:
        raise StopDownload('another collector is running')
    db.execute((HERE / 'documents.sql').read_text())
    pending = db.execute("""
        SELECT f.filing_id, f.receipt_date FROM disclosure.filings f
        LEFT JOIN disclosure.documents d USING (source, filing_id)
        WHERE f.source='DART' AND f.receipt_date >= %s AND f.receipt_date < %s
          AND (d.status IS NULL OR d.status='retry')
        ORDER BY (d.status IS NOT NULL), (f.receipt_date >= %s) DESC,
                 (f.market IN ('Y','K','N')) DESC,
                 f.receipt_date DESC, f.filing_id DESC LIMIT %s
    """, (start or year_before(end), end, prioritize_from or end, limit)).fetchall()
    counts = dict(saved=0, missing=0, retry=0)
    print(datetime.now(KST), 'batch', len(pending), flush=True)
    consecutive = 0
    for i, (number, day) in enumerate(pending, 1):
        if not re.fullmatch('[0-9]{14}', number):
            raise StopDownload('invalid filing ID')
        if shutil.disk_usage(ROOT).free < 10 * 1024**3:
            raise StopDownload('less than 10 GiB available')
        path = ROOT / 'data' / 'dart' / day.isoformat() / (number + '.zip')
        data, error = download(session, key, number, path)
        status = save(db, number, path, data, error)
        counts[status] += 1
        if i % 100 == 0 or error or i == len(pending):
            print(datetime.now(KST), number, counts, error or '', flush=True)
        consecutive = consecutive + 1 if status == 'retry' else 0
        if consecutive >= 5:
            raise StopDownload('five consecutive failed downloads')


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--as-of', type=date.fromisoformat, required=True)
    parser.add_argument('--limit', type=int, default=20000)
    args = parser.parse_args()
    key = api_key()
    with database() as db, requests.Session() as session:
        try:
            run(db, session, args.as_of, args.limit, key)
        except StopDownload as exc:
            raise SystemExit(str(exc)) from None


if __name__ == '__main__':
    main()
