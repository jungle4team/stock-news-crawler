"""Compare immutable DART archives or copy missing files during a paused cutover."""
import argparse
import os
from pathlib import Path

from news.database import database
from pipeline.archive import verify
from pipeline.storage import LocalArchives, s3_store

ROOT = Path(__file__).resolve().parents[1]


def compare(db, source, destination, *, copy=False):
    count = 0
    with db.transaction(), db.cursor('archive_inventory') as rows:
        db.execute('SET TRANSACTION READ ONLY')
        rows.execute("""SELECT document_id,input FROM pipeline.snapshots WHERE source='DART'
            UNION ALL SELECT filing_id,input FROM disclosure.archive_candidates c
            WHERE NOT EXISTS (SELECT FROM pipeline.snapshots s WHERE s.source='DART'
                AND s.document_id=c.filing_id AND s.input=c.input)""")
        for number, body in rows:
            relative = body['archive']['relative_path']
            try:
                data = verify(ROOT, number, body, store=source)
                if copy:
                    destination.put(relative, data)
                verify(ROOT, number, body, store=destination)
            except Exception as exc:
                exc.add_note(f'filing_id={number} relative_path={relative}')
                raise
            count += 1
    return count


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--copy', action='store_true', help='copy verified objects without replacing')
    parser.add_argument('--restore', action='store_true', help='read S3, verify or restore local files')
    args = parser.parse_args()
    if not os.environ.get('NEWS_DATABASE_URL'):
        parser.error('NEWS_DATABASE_URL is required')
    source = LocalArchives(ROOT)
    dest = s3_store(os.environ['DART_S3_BUCKET'], os.getenv('DART_S3_PREFIX', ''))
    if args.restore:
        source, dest = dest, source
    with database() as db:
        print('verified', compare(db, source, dest, copy=args.copy))


if __name__ == '__main__':
    main()
