"""Produce a synthetic pre-Outbox dataset for a disposable PostgreSQL 17 cluster."""
import argparse
import hashlib
from pathlib import Path
from zipfile import ZipFile, ZipInfo


def create(root):
    root.mkdir(parents=True, exist_ok=True)
    data = root / "data"
    data.mkdir(exist_ok=False)
    number = "20261229000001"
    path = data / "dart" / "2026-12-29" / f"{number}.zip"
    path.parent.mkdir(parents=True)
    with ZipFile(path, "x") as archive:
        archive.writestr(ZipInfo(f"{number}.xml"), b"<DOCUMENT>Legacy fixture</DOCUMENT>")
    raw = path.read_bytes()
    (data / "kr.jay.stock-news.dart-20261228.last").write_text("2026-12-29", encoding="ascii")

    # Main at 3e29ea3 (#12), immediately before the news Outbox merge (#18).
    with (root / "fixture.sql").open("x", encoding="utf-8") as sql:
        sql.write(f"""DO $fixture$
BEGIN
    IF to_regclass('pipeline.outbox') IS NOT NULL
       OR to_regclass('pipeline.snapshots') IS NOT NULL
       OR to_regclass('disclosure.api_usage') IS NOT NULL
       OR EXISTS (SELECT FROM news.news_articles)
       OR EXISTS (SELECT FROM news.history_runs)
       OR EXISTS (SELECT FROM disclosure.filings)
       OR EXISTS (SELECT FROM macro.economic_indicators) THEN
        RAISE EXCEPTION 'Fixture requires empty legacy tables on a disposable cluster';
    END IF;

    INSERT INTO news.news_articles
        (source, external_id, title, publisher, url, published_at, raw_data, content, content_status)
    VALUES ('PUBLISHER', 'jay-ec2-isolated-rehearsal-v1', 'Legacy item', 'Fixture',
            'https://example.invalid/legacy', '2026-12-29 00:00:00+00', '{{}}', 'Legacy body', 'saved');
    INSERT INTO news.history_runs (starts_at, ends_at)
    VALUES ('2026-09-27 00:00:00+00', '2026-12-27 00:00:00+00');
    INSERT INTO news.crawl_progress (run_id, publisher, kind, pattern, day)
    VALUES (1, 'Fixture', 'date', '/issues', '2026-12-26');
    INSERT INTO news.history_queue (run_id, publisher, url, title)
    VALUES (1, 'Fixture', 'https://example.invalid/pending', 'Pending item');

    INSERT INTO disclosure.filings (source, filing_id, corp_code, corp_name, market,
                                    report_name, receipt_date, source_url, raw_data)
    VALUES ('DART', '{number}', '00000001', 'Fixture', 'K',
            'Legacy filing', '2026-12-29', 'https://example.invalid/legacy-filing', '{{}}');
    INSERT INTO disclosure.documents (source, filing_id, status, file_path, size_bytes, sha256)
    VALUES ('DART', '{number}', 'saved', '{path.relative_to(root).as_posix()}',
            {len(raw)}, '{hashlib.sha256(raw).hexdigest()}');
    INSERT INTO disclosure.crawl_progress (source, receipt_date, total_count)
    VALUES ('DART', '2026-12-29', 1);
    INSERT INTO macro.economic_indicators (indicator_code, reference_date, frequency, unit,
                                           actual_value, source, source_url, status)
    VALUES ('USD_KRW', '2026-12-29', 'D', 'KRW', 1300, 'Fixture',
            'https://example.invalid/indicator', 'observed');
END
$fixture$;
""")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    create(parser.parse_args().directory)
