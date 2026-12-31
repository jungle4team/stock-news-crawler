"""Exercise migrated collector writes only on the dedicated fixture DB, then roll back."""
import hashlib
import io
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from disclosure import documents
from news.database import database

ARTICLE_ID = 9000001
FILING = "20261230000002"
ACQUIRED = datetime.fromisoformat("2026-12-30T00:05:00+00:00")
NEWS = dict(title="Offline item", publisher="Fixture", url="https://example.invalid/smoke",
            published_at="2026-12-30T00:00:00Z", content="Offline article body")


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def guard(db):
    # The deployment rehearsal uses the actual target DB name. Its data must be synthetic.
    require(db.execute("SELECT external_id FROM news.news_articles LIMIT 2").fetchall()
            == [("jay-ec2-isolated-rehearsal-v1",)], "Refusing non-fixture news database")
    require(db.execute("SELECT filing_id FROM disclosure.filings LIMIT 2").fetchall()
            == [("20261229000001",)], "Refusing non-fixture DART database")
    require(db.execute("""SELECT NOT EXISTS (SELECT FROM pipeline.snapshots)
                             AND NOT EXISTS (SELECT FROM pipeline.outbox)
                             AND NOT EXISTS (SELECT FROM pipeline.document_versions)""").fetchone()[0],
            "Expected empty pipeline before and after rehearsal")


def write_pair(db, archive, fetched):
    # Supply the identity explicitly, since a sequence increment would survive rollback.
    db.execute("""INSERT INTO news.news_articles
              (id, source, external_id, title, publisher, url, published_at, raw_data, content,
               content_status, content_fetched_at, published_at_source, published_at_precision)
        OVERRIDING SYSTEM VALUE VALUES
              (%s, 'PUBLISHER', 'jay-ec2-smoke', %s, %s, %s, %s, '{}', %s, 'saved', %s, 'RSS', 'SECOND')
        ON CONFLICT (id) DO UPDATE SET content=excluded.content,
                                       content_fetched_at=excluded.content_fetched_at""",
        (ARTICLE_ID, NEWS["title"], NEWS["publisher"], NEWS["url"], NEWS["published_at"],
         NEWS["content"], fetched))
    path = documents.ROOT / "data" / "dart" / "2026-12-30" / f"{FILING}.zip"
    documents.save(db, FILING, path, archive, None, collected_at=fetched, mode="BACKFILL")
    require(path.read_bytes() == archive, "ZIP bytes changed")


def verify_pair(db, archive):
    dart = dict(report_name="Smoke filing", corp_name="Fixture", corp_code="00000002",
                stock_code=None, receipt_date="2026-12-30", published_at=None,
                archive=dict(relative_path=f"2026-12-30/{FILING}.zip", size_bytes=len(archive),
                             sha256=hashlib.sha256(archive).hexdigest()))
    expected = {
        "PUBLISHER": (str(ARTICLE_ID), "NEWS", "REALTIME", NEWS, "RSS", "SECOND"),
        "DART": (FILING, "DISCLOSURE", "BACKFILL", dart, None, None),
    }
    for table in ("snapshots", "document_versions", "outbox"):
        require(db.execute(f"SELECT count(*) FROM pipeline.{table}").fetchone()[0] == 2,
                f"Unexpected pipeline.{table} count")
    rows = db.execute("""
        SELECT s.source, s.document_id, s.document_version, s.document_type, s.collection_mode,
               s.input, s.collected_at, s.snapshot_created_at, s.published_at_source,
               s.published_at_precision, o.event_id, o.created_at, o.payload
        FROM pipeline.snapshots s
        JOIN pipeline.document_versions v USING
            (source, document_id, document_version, document_type, collection_mode, input)
        JOIN pipeline.outbox o USING
            (source, document_id, document_version, document_type, collection_mode)
        WHERE o.event_type='documents.collected' AND o.published_at IS NULL
          AND o.processing_mode=s.collection_mode ORDER BY s.source""").fetchall()
    require([r[0] for r in rows] == sorted(expected), "Snapshot, view or pending event mismatch")
    for source, doc, version, kind, mode, body, fetched, created, evidence, precision, eid, ts, event in rows:
        require((doc, kind, mode, body, evidence, precision) == expected[source],
                f"Unexpected {source} content or publication evidence")
        require(version == 1 and fetched == ACQUIRED and created is not None,
                f"Unexpected {source} version or acquisition time")
        require(datetime.fromisoformat(event["occurred_at"]) == ts and event == {
            "schema_version": 1, "event_id": str(eid), "event_type": "documents.collected",
            "occurred_at": event["occurred_at"], "collection_mode": mode, "processing_mode": mode,
            "raw_ref": dict(source=source, document_id=doc, document_type=kind, document_version=1),
        }, f"Unexpected {source} event")
    return rows


def main():
    require(os.environ.get("NEWS_DATABASE_URL"), "Explicit rehearsal NEWS_DATABASE_URL required")
    payload = io.BytesIO()
    with ZipFile(payload, "w") as archive:
        archive.writestr(f"{FILING}.xml", b"<DOCUMENT>Offline test</DOCUMENT>")
    data = payload.getvalue()

    with (database() as db, TemporaryDirectory(dir="/tmp") as scratch,
          patch.object(documents, "ROOT", Path(scratch)),
          patch("requests.sessions.Session.request", side_effect=RuntimeError("HTTP forbidden")) as http):
        with db.transaction(force_rollback=True):
            guard(db)
            db.execute("""INSERT INTO disclosure.filings
                       (source, filing_id, corp_code, corp_name, market, report_name,
                        receipt_date, source_url, raw_data)
                       VALUES ('DART', %s, '00000002', 'Fixture', 'K', 'Smoke filing',
                               '2026-12-30', 'https://example.invalid/smoke-filing', '{}')""",
                       (FILING,))
            write_pair(db, data, ACQUIRED)
            first = verify_pair(db, data)
            write_pair(db, data, ACQUIRED + timedelta(minutes=5))
            require(verify_pair(db, data) == first, "Replaying identical input changed a version or event")
        guard(db)
        http.assert_not_called()
    print("Fixture only: news + DART snapshots, view, Outbox, timestamps, replay and rollback OK; HTTP calls 0.")


if __name__ == "__main__":
    main()
