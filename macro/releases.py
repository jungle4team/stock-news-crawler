"""Backfill verified publication times independently of observation imports."""
import csv
from datetime import date, datetime
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from news.database import database


CATALOG = Path(__file__).with_name("release_events.csv")
SOURCES = {
    "KR_BASE_RATE": ("bok_rss_pubdate", "www.bok.or.kr", "Asia/Seoul"),
    "US_POLICY_RATE": ("fomc_statement", "www.federalreserve.gov", "America/New_York"),
    "US_CPI": ("bls_embargo", "www.bls.gov", "America/New_York"),
    "US_UNEMPLOYMENT": ("bls_embargo", "www.bls.gov", "America/New_York"),
    "KR_CHIP_EXPORTS": ("motir_embargo", "www.motir.go.kr", "Asia/Seoul"),
}


def read_events(path=CATALOG):
    """Yield a single aware timestamp per policy change or reference month."""
    seen = set()
    with path.open(encoding="utf-8", newline="") as file:
        for row in csv.DictReader(file):
            code = row["indicator_code"]
            key = date.fromisoformat(row["event_key"])
            stamp = datetime.fromisoformat(row["released_at"])
            basis, host, timezone = SOURCES[code]
            url = urlsplit(row["evidence_url"])
            if (row["basis"] != basis or url.scheme != "https"
                    or url.hostname != host or not url.path.strip("/")):
                raise ValueError(f"Unexpected evidence for {code} {key}")
            if stamp.tzinfo is None or stamp.utcoffset() != stamp.astimezone(ZoneInfo(timezone)).utcoffset():
                raise ValueError(f"Invalid local UTC offset for {code} {key}")
            if (code, key) in seen:
                raise ValueError(f"Duplicate release for {code} {key}")
            seen.add((code, key))
            if code in ("KR_BASE_RATE", "US_POLICY_RATE"):
                if not 0 <= (key - stamp.date()).days <= 1:
                    raise ValueError(f"Check effective date for {code} {key}")
            elif key.day != 1 or stamp.date().replace(day=1) <= key:
                raise ValueError(f"Check reference month for {code} {key}")
            yield code, key, stamp


def apply_releases(db):
    """Use the caller's transaction. Timestamp enrichment is not a data revision."""
    db.execute("""CREATE TEMP TABLE stage_releases (
        indicator_code text, event_key date, released_at timestamptz NOT NULL,
        PRIMARY KEY (indicator_code, event_key)
    ) ON COMMIT DROP""")
    with db.cursor() as cur, cur.copy("COPY pg_temp.stage_releases FROM STDIN") as copy:
        for event in read_events():
            copy.write_row(event)
    changed = db.execute("""UPDATE macro.economic_indicators AS m
        SET released_at = r.released_at
        FROM pg_temp.stage_releases AS r
        WHERE m.indicator_code = r.indicator_code
          AND COALESCE(m.effective_from, m.reference_date) = r.event_key
          AND m.status <> 'unavailable'
          AND m.released_at IS NULL""").rowcount
    db.execute("DROP TABLE pg_temp.stage_releases")
    return changed


def main():
    with database() as db, db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(34278,4)")
        db.execute(Path(__file__).with_name("schema.sql").read_text())
        changed = apply_releases(db)
        counts = db.execute("""SELECT indicator_code, count(released_at), count(*),
                count(DISTINCT released_at)
            FROM macro.economic_indicators GROUP BY 1 ORDER BY 1""").fetchall()
    print(f"Filled {changed} timestamps.")
    for code, filled, rows, events in counts:
        print(f"{code}: {filled}/{rows} rows, {events} releases")


if __name__ == "__main__":
    main()
