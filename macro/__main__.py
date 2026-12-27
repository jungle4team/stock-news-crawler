"""One-shot import of ten years of public economic data into the local stock DB."""
import argparse
from datetime import date, datetime, timedelta
from pathlib import Path
from time import sleep
from zoneinfo import ZoneInfo

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from news.database import database
from . import sources as src
from .releases import apply_releases


def fetcher(session):
    retry = Retry(total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504],
                  allowed_methods={"GET", "POST"})
    session.mount("https://", HTTPAdapter(max_retries=retry))

    def fetch(url, payload=None):
        sleep(0.8)
        response = session.request("POST" if payload else "GET", url, json=payload, timeout=(8, 50))
        response.raise_for_status()
        return response.content

    return fetch


def ten_years_before(stop):
    try:
        return stop.replace(year=stop.year - 10)
    except ValueError:  # February 29
        return date(stop.year - 10, 2, 28)


def collect(fetch, stop):
    start = ten_years_before(stop)
    first_month, last_month = src.month_shift(stop, -120), src.month_shift(stop, -1)
    yield from src.policy("KR_BASE_RATE", "Bank of Korea", src.BOK,
                          src.bok_changes(fetch(src.BOK)), start, stop)
    yield from src.policy("US_POLICY_RATE", "Federal Reserve", src.FED,
                          src.fed_changes(fetch(src.FED)), start, stop)
    for parser, url in [(src.exchange_rates, src.H10), (src.oil, src.EIA)]:
        yield from (p for p in parser(fetch(url)) if start <= p.day < stop)
    for year in range(start.year, (stop - timedelta(days=1)).year + 1):
        rows = src.yields(fetch(src.TREASURY + str(year)), year)
        yield from (p for p in rows if start <= p.day < stop)
    # BLS v1 allows up to ten calendar years per request.
    for year in range(first_month.year, last_month.year + 1, 10):
        payload = {"seriesid": list(src.SERIES), "startyear": str(year),
                   "endyear": str(min(year + 9, last_month.year))}
        raw = fetch(src.BLS, payload)
        yield from (p for p in src.bls(raw) if first_month <= p.day <= last_month)
    yield from src.exports(fetch, first_month, last_month)


def validate(rows, stop):
    start = ten_years_before(stop)
    dates = {}
    for p in rows:
        if p.value is not None and not p.value.is_finite():
            raise ValueError(f"non-finite data: {p}")
        if p.value is None and p.source not in {"BLS " + s for s in src.SERIES}:
            raise ValueError(f"missing value: {p}")
        seen = dates.setdefault(p.code, set())
        if p.day in seen:
            raise ValueError(f"duplicate {p.code} {p.day}")
        seen.add(p.day)
    for code in ("KR_BASE_RATE", "US_POLICY_RATE"):
        days = dates[code]
        if min(days) != start or max(days) != stop-timedelta(days=1) or len(days) != (stop-start).days:
            raise ValueError(f"incomplete daily levels: {code}")
    months = {src.month_shift(stop, -i) for i in range(1, 121)}
    for code in ("US_CPI", "US_UNEMPLOYMENT", "KR_CHIP_EXPORTS"):
        if dates[code] != months:
            raise ValueError(f"{code}: check monthly data {sorted(dates[code] ^ months)}")
    for code in ("USD_KRW", "US_TREASURY_10Y", "WTI_SPOT"):
        days = sorted(dates[code])
        if (len(days) < 2350 or (stop-days[-1]).days > 21 or (days[0]-start).days > 10
                or any((b-a).days > 10 for a,b in zip(days, days[1:]))):
            raise ValueError(f"unexpected coverage gap: {code}")


def store(db, rows):
    with db.transaction():
        db.execute("SELECT pg_advisory_xact_lock(34278,4)")
        db.execute(Path(__file__).with_name("schema.sql").read_text())
        db.execute("""CREATE TEMP TABLE stage_indicators
            (LIKE macro.economic_indicators INCLUDING DEFAULTS INCLUDING INDEXES)
            ON COMMIT DROP""")
        with db.cursor() as cur, cur.copy("""COPY stage_indicators
                (indicator_code,reference_date,frequency,unit,actual_value,upper_value,
                 effective_from,source,source_url,report_date,status) FROM STDIN""") as copy:
            for p in rows:
                copy.write_row((p.code,p.day,p.frequency,p.unit,p.value,p.upper,p.effective,
                                p.source,p.url,p.report,p.status))
        db.execute("""DELETE FROM stage_indicators s USING macro.economic_indicators old
            WHERE (s.indicator_code,s.reference_date) = (old.indicator_code,old.reference_date)
              AND (to_jsonb(s)-'collected_at'-'released_at')
                = (to_jsonb(old)-'collected_at'-'released_at')""")
        revised = db.execute("""INSERT INTO macro.indicator_revisions
                (indicator_code,reference_date,prior_row)
            SELECT old.indicator_code,old.reference_date,to_jsonb(old)
            FROM macro.economic_indicators old
            JOIN stage_indicators USING(indicator_code,reference_date)""").rowcount
        writes = db.execute("""INSERT INTO macro.economic_indicators AS old
            SELECT * FROM stage_indicators
            ON CONFLICT (indicator_code,reference_date) DO UPDATE SET
                frequency=excluded.frequency, unit=excluded.unit,
                actual_value=excluded.actual_value, upper_value=excluded.upper_value,
                effective_from=excluded.effective_from, source=excluded.source,
                source_url=excluded.source_url, report_date=excluded.report_date,
                status=excluded.status, collected_at=excluded.collected_at,
                released_at=CASE WHEN excluded.status <> 'unavailable'
                    AND old.effective_from IS NOT DISTINCT FROM excluded.effective_from
                    THEN old.released_at END""").rowcount
        # A caller may group multiple imports in the same outer transaction.
        db.execute("DROP TABLE pg_temp.stage_indicators")
        apply_releases(db)
        return writes - revised, revised


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--as-of", type=date.fromisoformat,
                        default=datetime.now(ZoneInfo("Asia/Seoul")).date(),
                        help="exclusive day cutoff (KST), uses previous 120 calendar months")
    stop = parser.parse_args().as_of
    with requests.Session() as session:
        rows = list(collect(fetcher(session), stop))
    validate(rows, stop)
    with database() as db:
        added, updated = store(db, rows)
    print(f"Checked {len(rows)} rows. Inserted {added}, revised {updated}.")
    for code in sorted({p.code for p in rows}):
        group = [p for p in rows if p.code == code]
        print(code, min(p.day for p in group), max(p.day for p in group),
              len(group), "unavailable:", [p.day.isoformat() for p in group if p.value is None])


if __name__ == "__main__":
    main()
