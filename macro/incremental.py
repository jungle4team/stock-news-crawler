"""Append new observations from the eight macro sources, once per invocation."""
from datetime import datetime, timedelta
import logging
from zoneinfo import ZoneInfo

import requests

from news.database import database
from . import sources as src
from .http import fetcher
from .releases import read_events
from .rules import INDICATORS, validate_point, validate_release
from .storage import COLUMNS, collection_lock, record
from .publication import chip_time, find_time

KST = ZoneInfo("Asia/Seoul")
DAY = timedelta(days=1)
RATES = {
    "KR_BASE_RATE": ("Bank of Korea", src.BOK, src.bok_changes),
    "US_POLICY_RATE": ("Federal Reserve", src.FED, src.fed_changes),
}
MARKETS = {
    "USD_KRW": (src.H10, src.exchange_rows),
    "WTI_SPOT": (src.EIA, src.oil_rows),
}
BLS_IDS = {code: sid for sid, (code, _) in src.SERIES.items()}
CODES = (*RATES, *MARKETS, "US_TREASURY_10Y", *BLS_IDS, "KR_CHIP_EXPORTS")
LOG = logging.getLogger("macro")


def market_points(fetch, code, after, today):
    # These two ascending HTML tables have no date filter. Request just the
    # suffix and require overlap with our last saved day before moving forward.
    url, parse = MARKETS[code]
    size = 16384 + (today - after).days * 220
    doc = src.document(fetch(url, tail=size))
    points = list(parse(doc))
    if not any(p.day == after for p in points):
        raise ValueError(f"{code}: missing overlap at {after}, check the source table")
    return [p for p in points if after < p.day <= today]


def monthly_statistics(fetch, code, first, last):
    for year in range(first.year, last.year + 1, 10):
        payload = {"seriesid": [BLS_IDS[code]], "startyear": str(year),
                   "endyear": str(min(year + 9, last.year))}
        for p in src.bls(fetch(src.BLS, payload)):
            if first <= p.day <= last:
                yield p


def monthly_exports(fetch, first, last, times):
    reports = src.export_reports(fetch, first, last, recent=True)
    for month in sorted(m for m in reports if first <= m <= last):
        posted, link = reports[month]
        raw, url = src.export_pdf(fetch, link)
        # Import the bulletin's new month only. Its older columns can be revisions.
        point = src.chip_report(raw, month, posted, url)[-1]
        stamp = chip_time(raw, month)
        if stamp:
            times[point.code, month] = stamp
        yield point


def treasury_points(fetch, start, stop):
    month = src.month_shift(start, 0)
    url = src.TREASURY.replace("field_tdr_date_value=", "field_tdr_date_value_month=")
    while month < stop:
        raw = fetch(url + month.strftime("%Y%m"))
        for p in src.yields(raw, month.year):
            if p.day.month != month.month:
                raise ValueError("Treasury returned the wrong month")
            if start <= p.day < stop:
                yield p
        month = src.month_shift(month, 1)


def new_points(fetch, code, after, today, times):
    """The watermark is exclusive. Never invoke the ten-year collect() path."""
    if code in RATES:
        name, url, parse = RATES[code]
        # Never freeze the old rate for today at 09:00 before a decision.
        # A confirmed change can be recorded immediately. Otherwise carry the
        # last effective rate forward only for completed calendar days.
        points = src.policy(code, name, url, parse(fetch(url)), after + DAY, today + DAY)
        yield from (p for p in points if p.day < today or p.day == p.effective)
    elif code in MARKETS:
        yield from market_points(fetch, code, after, today)
    elif code == "US_TREASURY_10Y":
        yield from treasury_points(fetch, after + DAY, today + DAY)
    else:
        first, last = src.month_shift(after, 1), src.month_shift(today, -1)
        if first > last:
            return
        if code in BLS_IDS:
            yield from monthly_statistics(fetch, code, first, last)
        elif code == "KR_CHIP_EXPORTS":
            yield from monthly_exports(fetch, first, last, times)
        else:
            raise ValueError(f"Unknown indicator {code}")


def prepare(fetch, code, after, now, times, *, last_effective=None):
    if now.utcoffset() is None:
        raise ValueError("Missing collection timezone")
    # The scheduler runs on Seoul time. A US observation day may still be open.
    today = now.astimezone(ZoneInfo(INDICATORS[code].timezone)).date()
    points = sorted(new_points(fetch, code, after, today, times), key=lambda p: p.day)
    records = []
    seen = set()
    for p in points:
        validate_point(p)
        if p.code != code or not after < p.day <= today or p.day in seen:
            raise ValueError(f"Invalid incremental observation: {code} {p.day}")
        if last_effective is not None and p.effective < last_effective:
            raise ValueError(f"{code} {p.day}: effective date moved backwards")
        seen.add(p.day)
        key = (code, p.effective or p.day)
        if p.value is not None and key not in times and (code in RATES or code in BLS_IDS):
            try:
                times[key] = find_time(fetch, p)
            except Exception as exc:
                LOG.warning("%s %s release metadata unavailable: %s", *key, exc)
                times[key] = None
        # Even a missing placeholder must not advance the marker before a
        # verified release. Missing observations never get publication times.
        stamp = times.get(key)
        if stamp is not None:
            validate_release(*key, stamp)
            if stamp > now:
                break
        records.append(record(p, stamp if p.value is not None else None))
    return records


def append(db, records):
    if not records:
        return 0
    with db.transaction(), db.cursor() as cur:
        cur.executemany(f"""INSERT INTO macro.economic_indicators ({COLUMNS})
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (indicator_code, reference_date) DO NOTHING""", records)
        return cur.rowcount


def update(db, fetch, now):
    """Keep successful sources committed even if another publisher is down."""
    with collection_lock(db) as acquired:
        if not acquired:
            LOG.info("Another macro import is active, skipping this run")
            return 0, 0
        latest = db.execute("""SELECT DISTINCT ON (indicator_code)
                indicator_code, reference_date, effective_from, released_at
            FROM macro.economic_indicators WHERE indicator_code = ANY(%s)
            ORDER BY indicator_code, reference_date DESC""", (list(CODES),)).fetchall()
        markers = {code: (day, effective) for code, day, effective, _ in latest}
        times = {(code, day): stamp for code, day, stamp in read_events()}
        for code, _, effective, stamp in latest:
            if effective and stamp:
                times[code, effective] = stamp
        added = failed = 0
        for code in CODES:
            try:
                if code not in markers:
                    raise ValueError("Missing baseline. Run the initial macro import first.")
                after, last_effective = markers[code]
                records = prepare(fetch, code, after, now, times, last_effective=last_effective)
                inserted = append(db, records)
                added += inserted
                LOG.info("%s after=%s inserted=%d", code, after, inserted)
            except Exception:
                failed += 1
                LOG.exception("%s failed, will retry from the last saved date", code)
        return added, failed


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    now = datetime.now(KST)
    LOG.info("Starting incremental update %s", now.isoformat())
    with database() as db, requests.Session() as session:
        added, failed = update(db, fetcher(session), now)
    LOG.info("Finished inserted=%d failed=%d", added, failed)
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
