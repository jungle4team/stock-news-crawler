"""Read-only triage of previously saved article bodies. Never request a publisher URL."""

import argparse
import csv
import os
import sys
from pathlib import Path

import psycopg
from lxml import etree
from psycopg.rows import dict_row

from news.bodies import check_text, normalize
from news.direct import read_page

PUBLISHERS = ['KBS', '뉴시스', '오마이뉴스', '이데일리', '노컷뉴스', '한경비즈니스', '한국경제TV', '디지털데일리']
COLUMNS = ['source', 'document_id', 'document_version', 'publisher', 'action', 'reason']

# Compare different original URLs, not duplicate NAVER/PUBLISHER rows for one story.
# Restrict the grouping and the snapshot lookups to the requested ID range.
ARTICLES = """
WITH endings AS (
    SELECT id, publisher, coalesce(nullif(content_url,''),url) AS origin,
           right(regexp_replace(content,'[[:space:]]+','','g'),110) AS ending
    FROM news.news_articles
    WHERE id BETWEEN %s AND %s AND publisher=ANY(%s)
      AND source IN ('PUBLISHER','NAVER') AND content ~ '[^[:space:]]'
), flags AS (
    SELECT id, length(ending)=110 AND min(origin) OVER peers <> max(origin) OVER peers AS repeated
    FROM endings WINDOW peers AS (PARTITION BY publisher, ending)
)
SELECT a.source,a.id::text AS document_id,v.document_version,a.publisher,
       a.title,a.summary,a.content,f.repeated
FROM flags f JOIN news.news_articles a ON a.id=f.id
LEFT JOIN LATERAL (
    SELECT document_version,input FROM pipeline.snapshots
    WHERE source=a.source AND document_id=a.id::text
    ORDER BY document_version DESC LIMIT 1
) v ON v.input=pipeline.news_input(a)
ORDER BY a.id
"""


def classify(row, html_dir):
    version = row['document_version'] or 'legacy'
    name = f"{row['source']}-{row['document_id']}-{version}.html"
    try:
        page = (html_dir / name).read_bytes() if html_dir else None
    except FileNotFoundError:
        page = None
    except OSError:
        return 'REVIEW', 'unreadable_file'

    if page is None:
        # A common ending can also be a legitimate disclaimer. Never enqueue it here.
        if row['repeated']:
            return 'RECOLLECT', 'repeated_ending'
        summary = row['summary']
        if summary and len(normalize(summary)) >= 32 and not check_text(row['content'], summary):
            return 'RECOLLECT', 'preview_check_failed'
        return 'UNVERIFIED', 'no_html'

    try:
        title, body = read_page(page, row['publisher'], row['title'])
    except (ValueError, etree.LxmlError):
        return 'REVIEW', 'invalid_html'
    if not title:
        return 'REVIEW', 'headline_or_access'
    if not body or (row['source'] == 'NAVER' and not check_text(body, row['summary'])):
        return 'REVIEW', 'body_or_preview'
    # Keep decimal points, units and signs when checking for a change.
    if body.split() == row['content'].split():
        return 'UNCHANGED', 'same_text'
    return 'REEXTRACT', 'different_text'


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--first-id', type=int, required=True)
    parser.add_argument('--last-id', type=int, required=True)
    parser.add_argument('--html-dir', type=Path)
    args = parser.parse_args(argv)
    if not 1 <= args.first_id <= args.last_id:
        parser.error('expected 1 <= first-id <= last-id')
    if args.html_dir and not args.html_dir.is_dir():
        parser.error('expected an existing HTML directory')
    if not os.environ.get('NEWS_DATABASE_URL'):
        parser.error('set NEWS_DATABASE_URL explicitly')

    writer = csv.writer(sys.stdout)
    with psycopg.connect(os.environ['NEWS_DATABASE_URL'], row_factory=dict_row) as db:
        db.read_only = True
        with db.cursor(name='body_audit') as rows:
            rows.itersize = 100
            rows.execute(ARTICLES, (args.first_id, args.last_id, PUBLISHERS))
            writer.writerow(COLUMNS)
            for row in rows:
                action, reason = classify(row, args.html_dir)
                writer.writerow([row[key] for key in COLUMNS[:4]] + [action, reason])


if __name__ == '__main__':
    main()
