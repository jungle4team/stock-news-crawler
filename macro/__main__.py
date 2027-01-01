"""One-shot import of ten years of public economic data into the local stock DB."""
import argparse
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import requests

from news.database import database
from . import sources as src
from .http import fetcher
from .rules import validate_point
from .storage import collection_lock, store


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
        validate_point(p)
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--as-of", type=date.fromisoformat,
                        default=datetime.now(ZoneInfo("Asia/Seoul")).date(),
                        help="exclusive day cutoff (KST), uses previous 120 calendar months")
    stop = parser.parse_args().as_of
    # A later replay must not commit while an older ten-year download is in flight.
    with database() as db, collection_lock(db) as acquired:
        if not acquired:
            raise RuntimeError("Another macro import is active")
        with requests.Session() as session:
            rows = list(collect(fetcher(session), stop))
        validate(rows, stop)
        added, updated = store(db, rows)
    print(f"Checked {len(rows)} rows. Inserted {added}, revised {updated}.")
    for code in sorted({p.code for p in rows}):
        group = [p for p in rows if p.code == code]
        print(code, min(p.day for p in group), max(p.day for p in group),
              len(group), "unavailable:", [p.day.isoformat() for p in group if p.value is None])


if __name__ == "__main__":
    main()
