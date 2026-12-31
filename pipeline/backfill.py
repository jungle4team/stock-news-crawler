"""Reconcile a consistent crawler snapshot against an AI worker completion export."""

import argparse
import csv
import os
import re
from contextlib import suppress
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

from pipeline.archive import INVALID, verify
from pipeline.storage import storage_for

ROOT = Path(__file__).resolve().parents[1]
COLUMNS = ['source', 'document_id', 'document_version']


def completed_keys(stream):
    reader = csv.DictReader(stream)
    if reader.fieldnames != COLUMNS:
        raise ValueError('expected source,document_id,document_version')
    for row in reader:
        source, doc, version = (row[k] for k in COLUMNS)
        pattern = '[0-9]{14}' if source == 'DART' else '[1-9][0-9]*'
        if (
            None in row
            or source not in ('DART', 'PUBLISHER', 'NAVER')
            or not re.fullmatch(pattern, doc or '')
            or not re.fullmatch('[1-9][0-9]*', version or '')
        ):
            raise ValueError(f'invalid completion key at line {reader.line_num}')
        yield source, doc, int(version)


CANDIDATES = """
WITH candidates AS (
    SELECT source,document_id,document_version,document_type,collection_mode,input,
           published_at_source,published_at_precision
    FROM pipeline.snapshots
    UNION ALL
    SELECT a.source,a.id::text,1,'NEWS',a.collection_mode,pipeline.news_input(a),
           a.published_at_source,a.published_at_precision
    FROM news.news_articles a
    WHERE NOT EXISTS (SELECT FROM pipeline.snapshots s
                      WHERE s.source=a.source AND s.document_id=a.id::text)
    UNION ALL
    SELECT 'DART',d.filing_id,1,'DISCLOSURE',d.collection_mode,d.input,
           CASE WHEN f.published_at IS NOT NULL THEN f.published_at_source END,
           CASE WHEN f.published_at IS NOT NULL THEN f.published_at_precision END
    FROM disclosure.archive_candidates d
    JOIN disclosure.filings f ON f.source='DART' AND f.filing_id=d.filing_id
    WHERE NOT EXISTS (SELECT FROM pipeline.snapshots s
                      WHERE s.source='DART' AND s.document_id=d.filing_id)
)
SELECT c.*, done.source IS NOT NULL FROM candidates c
LEFT JOIN completed done USING(source,document_id,document_version)
WHERE c.input IS NOT NULL AND NOT EXISTS (
    SELECT FROM pipeline.outbox o WHERE o.source=c.source AND o.document_id=c.document_id
    AND o.document_version=c.document_version AND o.event_type='documents.collected')
"""


def _candidate_cursor(reader, completed):
    reader.execute('BEGIN ISOLATION LEVEL REPEATABLE READ')
    try:
        reader.execute("""CREATE TEMP TABLE completed(source text,document_id text,
                       document_version integer) ON COMMIT DROP""")
        with reader.cursor().copy('COPY completed FROM STDIN') as copy:
            for key in completed:
                copy.write_row(key)
        reader.execute('CREATE INDEX ON completed(source,document_id,document_version)')
        reader.execute('ANALYZE completed')
        reader.execute('DECLARE initial_documents CURSOR WITH HOLD FOR ' + CANDIDATES)
        # Materializing WITH HOLD can produce a second COMMIT result containing
        # the server error. execute() checks both results, unlike transaction().
        reader.execute('COMMIT')
    except BaseException:
        with suppress(psycopg.Error):
            reader.rollback()
        raise

    # Attach only after commit releases source locks. A failed commit drops the cursor.
    return reader.cursor('initial_documents', withhold=True)


def reconcile(reader, writer, completed, root=ROOT):
    if completed is None:
        raise ValueError('AI worker completion export required')
    store = storage_for(root)
    registered = invalid = 0
    with _candidate_cursor(reader, completed) as rows:
        for src, doc, version, kind, mode, body, origin, precision, done in rows:
            if kind == 'DISCLOSURE':
                try:
                    verify(root, doc, body, store)
                except INVALID + (OSError,):
                    invalid += 1
                    continue
            # Short independent commits. A live writer may already have won.
            with writer.transaction():
                writer.execute(
                    """INSERT INTO pipeline.snapshots
                        (source,document_id,document_version,document_type,collection_mode,
                         input,published_at_source,published_at_precision)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                    (src, doc, version, kind, mode, Jsonb(body), origin, precision),
                )
                if not done:
                    result = writer.execute(
                        """SELECT pipeline.enqueue(s,'BACKFILL')
                        FROM pipeline.snapshots s WHERE source=%s AND document_id=%s
                        AND document_version=%s AND input=%s""",
                        (src, doc, version, Jsonb(body)),
                    ).fetchone()
                    registered += bool(result and result[0])
    return registered, invalid


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--completed', type=Path, required=True)
    args = parser.parse_args()
    url = os.environ['NEWS_DATABASE_URL']
    with (
        args.completed.open(encoding='utf-8', newline='') as stream,
        psycopg.connect(url, autocommit=True) as reader,
        psycopg.connect(url, autocommit=True) as writer,
    ):
        count, invalid = reconcile(reader, writer, completed_keys(stream))
    print('registered', count, 'invalid archives', invalid)


if __name__ == '__main__':
    main()
