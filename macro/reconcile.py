"""Recheck one historical macro series in the half-open interval [start, end)."""
import argparse
from datetime import date, datetime
from zoneinfo import ZoneInfo

import requests

from news.database import database
from . import sources as src
from .http import fetcher
from .incremental import BLS_IDS, DAY, RATES, monthly_statistics, treasury_points
from .rules import INDICATORS
from .storage import store


def check_window(code, start, end):
    spec = INDICATORS[code]
    if spec.frequency == "M" and (start.day != 1 or end.day != 1):
        raise ValueError("Monthly boundaries must be the first of the month")
    today = datetime.now(ZoneInfo(spec.timezone)).date()
    if not start < end <= today:
        raise ValueError("Expected start < end <= today in the source timezone")


def historical_points(fetch, code, start, end):
    if code in RATES:
        name, url, parse = RATES[code]
        yield from src.policy(code, name, url, parse(fetch(url)), start, end)
    elif code in ("USD_KRW", "WTI_SPOT"):
        # A suffix fetch cannot guarantee overlap with an arbitrary past date.
        points = src.exchange_rates(fetch(src.H10)) if code == "USD_KRW" else src.oil(fetch(src.EIA))
        yield from (p for p in points if start <= p.day < end)
    elif code == "US_TREASURY_10Y":
        yield from treasury_points(fetch, start, end)
    elif code in BLS_IDS:
        yield from monthly_statistics(fetch, code, start, src.month_shift(end, -1))
    elif code == "KR_CHIP_EXPORTS":
        yield from src.exports(fetch, start, src.month_shift(end, -1), latest=True)
    else:
        raise ValueError(f"Unknown indicator {code}")


def reconcile(db, fetch, code, start, end):
    """Repair earlier gaps without moving the incremental high-water mark."""
    check_window(code, start, end)
    if not db.execute("SELECT pg_try_advisory_lock(34278,4)").fetchone()[0]:
        raise RuntimeError("Another macro import is active")
    try:
        latest = db.execute("""SELECT max(reference_date) FROM macro.economic_indicators
            WHERE indicator_code = %s""", (code,)).fetchone()[0]
        if latest is None or latest < start:
            raise ValueError("No baseline for this range. Run the full or incremental import first.")
        after_latest = src.month_shift(latest, 1) if INDICATORS[code].frequency == "M" else latest + DAY
        end = min(end, after_latest)
        existing = {row[0] for row in db.execute("""SELECT reference_date
            FROM macro.economic_indicators WHERE indicator_code = %s
            AND reference_date >= %s AND reference_date < %s""", (code, start, end))}
        rows = list(historical_points(fetch, code, start, end))
        seen = set()
        for p in rows:
            if p.code != code or not start <= p.day < end or p.day in seen:
                raise ValueError(f"Unexpected or duplicate point for {code} {p.day}")
            seen.add(p.day)
        # Silence is not an explicit missing observation. Do not commit a partial replay.
        omitted = existing - seen
        if omitted:
            raise ValueError(f"{code}: source omitted {len(omitted)} stored keys from {min(omitted)}")
        return store(db, rows)
    finally:
        db.execute("SELECT pg_advisory_unlock(34278,4)")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--code", choices=INDICATORS, required=True)
    parser.add_argument("--start", type=date.fromisoformat, required=True, help="inclusive reference day")
    parser.add_argument("--end", type=date.fromisoformat, required=True, help="exclusive reference day")
    args = parser.parse_args()
    try:
        check_window(args.code, args.start, args.end)
    except ValueError as exc:
        parser.error(str(exc))
    with database() as db, requests.Session() as session:
        added, revised = reconcile(db, fetcher(session), args.code, args.start, args.end)
    print(f"{args.code}: inserted {added}, revised {revised}.")


if __name__ == "__main__":
    main()
