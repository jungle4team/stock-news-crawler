"""Download and version original OpenDART archives for daily and historical runs."""
import argparse
import hashlib
import re
import shutil
import time
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import requests
from psycopg.types.json import Jsonb

from disclosure.__main__ import HERE, api_key, year_before
from news.database import database
from disclosure.budget import Exhausted, Metered
from pipeline.archive import INVALID, install, validate, verify

ROOT = HERE.parent
URL = 'https://opendart.fss.or.kr/api/document.xml'
KST = ZoneInfo('Asia/Seoul')


# Bytes supplied directly to save() are verified now. Explicit None denotes
# a recovered archive whose original acquisition time is unknown.
_FRESH_BYTES = object()


class StopDownload(Exception):
    pass


def download(session, key, number, path):
    """Return bytes, error and time of verification for a new network response."""
    if path.exists():
        data = path.read_bytes()
        try:
            validate(data, number)
            return data, None, None  # Interrupted write. Original acquisition time unknown.
        except INVALID:
            pass  # Fetch a replacement without overwriting the damaged file.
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
            if error == '020' and isinstance(session, Metered):
                session.block()
                raise Exhausted('OpenDART 020')
            if error in ('013', '014'):
                return None, error, None
            if error not in ('800', '900', 'unexpected_response'):
                raise StopDownload('OpenDART ' + error)
            continue
        try:
            validate(data, number)
        except INVALID:
            error = 'bad_zip'
            continue
        collected_at = datetime.now(KST)
        return data, None, collected_at
    return None, error, None


def capture(db, number, route, collected_at=None):
    row = db.execute("""SELECT d.collection_mode,d.input,
                        CASE WHEN f.published_at IS NOT NULL THEN f.published_at_source END,
                        CASE WHEN f.published_at IS NOT NULL THEN f.published_at_precision END
                        FROM disclosure.archive_candidates d
                        JOIN disclosure.filings f ON f.source='DART' AND f.filing_id=d.filing_id
                        WHERE d.filing_id=%s""", (number,)).fetchone()
    if not row:
        raise ValueError('no saved archive candidate')
    mode, body, source, precision = row
    verify(ROOT, number, body)
    db.execute("SELECT pipeline.capture('DART',%s,%s,%s,%s,%s,%s,%s)",
               (number, mode, Jsonb(body), route, collected_at, source, precision))


def _store_archive(db, number, path, digest, data, *, recovering):
    """The caller holds the filing lock. A missing file does not free its name."""
    paths = db.execute("""
        SELECT input #>> '{archive,relative_path}', input #>> '{archive,sha256}'
        FROM pipeline.snapshots WHERE source='DART' AND document_id=%s
        ORDER BY document_version DESC
    """, (number,)).fetchall()
    legacy = db.execute("""SELECT input #>> '{archive,relative_path}', input #>> '{archive,sha256}'
        FROM disclosure.archive_candidates WHERE filing_id=%s""", (number,)).fetchone()
    if legacy:
        paths.insert(0, legacy)
    base = ROOT / 'data' / 'dart'
    hashed = path.with_suffix(f'.{digest}.zip')
    relative = path.relative_to(base).as_posix()
    known = next((name for name, sha in paths if sha == digest), None)
    if known:
        target = base / known
        if target not in (path, hashed) or any(name == known and sha != digest for name, sha in paths):
            raise ValueError('inconsistent archive history')
    elif any(name == relative for name, _ in paths) or hashed.exists():
        target = hashed
    else:
        target = path
    if not target.resolve().is_relative_to(base.resolve()) or target.is_symlink():
        raise ValueError('invalid destination')
    try:
        install(target, data)
    except FileExistsError:
        # A foreign/damaged file has no right to displace a committed reference.
        if known or target == hashed:
            raise
        target = hashed
        install(target, data)
    if recovering and known:
        # A replay of an older committed digest must not revert the latest version.
        return None
    return target


def save(db, number, path, data, error, collected_at=_FRESH_BYTES, *, mode='BACKFILL', recovering=False):
    status = 'saved' if data else ('missing' if error in ('013', '014') else 'retry')
    digest = None
    if data:
        validate(data, number)
        if collected_at is _FRESH_BYTES:
            collected_at = datetime.now(KST)
        digest = hashlib.sha256(data).hexdigest()

    with db.transaction():
        request_mode, day = db.execute("""SELECT archive_request_mode, receipt_date FROM disclosure.filings
            WHERE source='DART' AND filing_id=%s FOR UPDATE""", (number,)).fetchone()
        if data:
            expected = ROOT / 'data' / 'dart' / day.isoformat() / (number + '.zip')
            if not re.fullmatch('[0-9]{14}', number) or path != expected:
                raise ValueError('invalid destination')
            path = _store_archive(db, number, path, digest, data, recovering=recovering)
            if path is None:
                return status
        previous = db.execute("""SELECT status FROM disclosure.documents
            WHERE source='DART' AND filing_id=%s""", (number,)).fetchone()
        if previous == ('saved',):
            if not data:
                return status  # A failed refresh must not erase the last good archive.
            if not db.execute("""SELECT 1 FROM pipeline.snapshots
                    WHERE source='DART' AND document_id=%s""", (number,)).fetchone():
                capture(db, number, None)
        elif request_mode is not None:
            # First save, including interrupted downloads recovered via --recover.
            mode = request_mode
        db.execute("""
            INSERT INTO disclosure.documents AS d
                (source, filing_id, status, file_path, size_bytes, sha256, error_code, collection_mode)
            VALUES ('DART', %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (source, filing_id) DO UPDATE SET
                status=excluded.status, file_path=excluded.file_path,
                size_bytes=excluded.size_bytes, sha256=excluded.sha256,
                collection_mode=CASE WHEN d.status='saved' THEN d.collection_mode
                                     ELSE excluded.collection_mode END,
                error_code=excluded.error_code, checked_at=now()
        """, (number, status, str(path.relative_to(ROOT)) if data else None,
              len(data) if data else None, digest, error, mode if data else None))
        if data:
            capture(db, number, mode, collected_at)
    return status


def reserve_backfill(db, number):
    # Collectors use autocommit. Commit the intent before a download or file
    # installation can be interrupted, without overwriting the first choice.
    db.execute("""UPDATE disclosure.filings SET archive_request_mode='BACKFILL'
        WHERE source='DART' AND filing_id=%s AND archive_request_mode IS NULL""", (number,))


def live_pending(db, start, end, limit):
    # Bound both queues before merging. The last slot goes to the oldest retry
    # even when new receipts alone would fill the batch.
    fresh = db.execute("""
        SELECT f.filing_id, f.receipt_date, NULL FROM disclosure.filings f
        WHERE f.source='DART' AND f.archive_request_mode='REALTIME'
          AND f.receipt_date >= %s AND f.receipt_date < %s
          AND NOT EXISTS (SELECT FROM disclosure.documents d
                          WHERE d.source=f.source AND d.filing_id=f.filing_id)
        ORDER BY (f.market IN ('Y','K','N')) DESC, f.receipt_date DESC, f.filing_id DESC
        LIMIT %s
    """, (start, end, limit)).fetchall()
    retries = db.execute("""
        SELECT f.filing_id, f.receipt_date, coalesce(d.error_code, '') FROM disclosure.filings f
        JOIN disclosure.documents d USING (source, filing_id)
        WHERE f.source='DART' AND f.archive_request_mode='REALTIME'
          AND f.receipt_date >= %s AND f.receipt_date < %s AND d.status='retry'
          AND (f.receipt_date >= %s OR d.error_code IS NULL
               OR d.error_code NOT IN ('not_ready', 'not_ready_wait'))
          AND (d.error_code IS DISTINCT FROM 'not_ready_wait'
               OR d.checked_at <= now() - interval '30 minutes')
        ORDER BY d.checked_at, f.filing_id DESC LIMIT %s
    """, (start, end, end - timedelta(days=2), max(1, limit - len(fresh)))).fetchall()
    if limit == 1 and fresh and retries:
        last = db.execute("""SELECT last_live_retry FROM disclosure.api_usage
            WHERE last_live_retry IS NOT NULL ORDER BY day DESC LIMIT 1""").fetchone()
        if last == (False,):
            return retries
    if limit > 1 and retries and len(fresh) == limit:
        fresh.pop()
    return (fresh + retries)[:limit]


def run(db, session, end, limit, key, *, start=None, prioritize_from=None, live_only=False):
    if not live_only:
        if not db.execute("SELECT pg_try_advisory_lock(hashtext('disclosure.documents'))").fetchone()[0]:
            raise StopDownload('another collector is running')
        db.execute((HERE / 'documents.sql').read_text())
        pending = db.execute("""
            SELECT f.filing_id, f.receipt_date, d.error_code FROM disclosure.filings f
            LEFT JOIN disclosure.documents d USING (source, filing_id)
            WHERE f.source='DART' AND f.receipt_date >= %s AND f.receipt_date < %s
              AND (d.status IS NULL OR d.status='retry')
            ORDER BY (d.status IS NOT NULL), (f.receipt_date >= %s) DESC,
                     (f.market IN ('Y','K','N')) DESC,
                     f.receipt_date DESC, f.filing_id DESC LIMIT %s
        """, (start or year_before(end), end, prioritize_from or end, limit)).fetchall()
    else:
        pending = live_pending(db, start or year_before(end), end, limit)
    counts = {'saved': 0, 'missing': 0, 'retry': 0}
    print(datetime.now(KST), 'batch', len(pending), flush=True)
    consecutive = 0
    for i, (number, day, previous_error) in enumerate(pending, 1):
        if not re.fullmatch('[0-9]{14}', number):
            raise StopDownload('invalid filing ID')
        if shutil.disk_usage(ROOT).free < 10 * 1024**3:
            raise StopDownload('less than 10 GiB available')
        path = ROOT / 'data' / 'dart' / day.isoformat() / (number + '.zip')
        if not path.resolve().is_relative_to((ROOT / 'data' / 'dart').resolve()):
            raise StopDownload('invalid archive destination')
        # Separate live and bulk loops. Only this receipt is locked during HTTP.
        lock = (int(number),)
        if not db.execute('SELECT pg_try_advisory_lock(%s::bigint)', lock).fetchone()[0]:
            continue
        try:
            if db.execute("""SELECT 1 FROM disclosure.documents WHERE source='DART'
                    AND filing_id=%s AND status IN ('saved','missing')""", (number,)).fetchone():
                continue
            if not live_only:
                reserve_backfill(db, number)
            data, error, collected_at = download(session, key, number, path)
            unavailable = live_only and error in ('013', '014')
            if unavailable:
                repeated = previous_error in ('not_ready', 'not_ready_wait')
                error = 'not_ready_wait' if repeated else 'not_ready'
            status = save(db, number, path, data, error, collected_at)
        finally:
            db.execute('SELECT pg_advisory_unlock(%s::bigint)', lock)
        if live_only and i == len(pending):
            db.execute("""UPDATE disclosure.api_usage SET last_live_retry=%s
                WHERE day=(SELECT max(day) FROM disclosure.api_usage)""", (previous_error is not None,))
        counts[status] += 1
        if i % 100 == 0 or error or i == len(pending):
            print(datetime.now(KST), number, counts, error or '', flush=True)
        consecutive = consecutive + 1 if status == 'retry' and not unavailable else 0
        if consecutive >= 5:
            raise StopDownload('five consecutive failed downloads')
    return counts


def recover(db, number, digest, mode):
    """Replay a specific interrupted write, never guess which ZIP was intended."""
    if not re.fullmatch('[0-9]{14}', number) or not re.fullmatch('[0-9a-f]{64}', digest):
        raise ValueError('expected filing ID and sha256')
    with db.transaction():
        day, = db.execute("""SELECT receipt_date FROM disclosure.filings
            WHERE source='DART' AND filing_id=%s FOR UPDATE""", (number,)).fetchone()
        base = ROOT / 'data' / 'dart'
        path = base / day.isoformat() / (number + '.zip')
        for candidate in (path, path.with_suffix('.' + digest + '.zip')):
            if candidate.is_symlink() or not candidate.is_file() or not candidate.resolve().is_relative_to(base.resolve()):
                continue
            data = candidate.read_bytes()
            if hashlib.sha256(data).hexdigest() == digest:
                return save(db, number, path, data, None, collected_at=None, mode=mode, recovering=True)
        raise ValueError('no matching local archive')


def main():
    parser = argparse.ArgumentParser()
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument('--as-of', type=date.fromisoformat)
    action.add_argument('--recover', nargs=2, metavar=('FILING_ID', 'SHA256'))
    parser.add_argument('--recovery-mode', choices=('REALTIME', 'BACKFILL'))
    parser.add_argument('--limit', type=int, default=20000)
    args = parser.parse_args()
    if args.recover:
        if not args.recovery_mode:
            parser.error('--recover requires --recovery-mode')
        with database() as db:
            recover(db, *args.recover, args.recovery_mode)
        return
    key = api_key()
    with database() as db, requests.Session() as session:
        try:
            db.execute((HERE / 'schema.sql').read_text())
            run(db, Metered(db, session), args.as_of, args.limit, key)
        except (StopDownload, Exhausted) as exc:
            raise SystemExit(str(exc)) from None


if __name__ == '__main__':
    main()
