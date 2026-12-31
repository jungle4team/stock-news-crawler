"""Collect one year of OpenDART filing metadata, committing one complete day at a time."""
import argparse
import os
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import requests
from psycopg.types.json import Jsonb

from news.database import database
from disclosure.budget import Exhausted, Metered

HERE = Path(__file__).resolve().parent
URL = "https://opendart.fss.or.kr/api/list.json"
PAGE_SIZE = 100


def api_key():
    values = {}
    path = HERE.parent / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            name, _, value = line.partition("=")
            values[name.strip()] = value.strip().strip("\"'")
    for name in ("DART_API_KEY", "OPENDART_API_KEY", "OPEN_DART_API_KEY"):
        key = os.getenv(name) or values.get(name)
        if key:
            return key
    raise SystemExit("저장소 .env 또는 환경변수에 DART_API_KEY를 설정하세요.")


def year_before(end):
    try:
        return end.replace(year=end.year - 1)
    except ValueError:
        return end.replace(year=end.year - 1, day=28)


def fetch(session, key, day, page, *, newest=False):
    params = dict(crtfc_key=key, bgn_de=day, end_de=day, last_reprt_at="N",
                  page_no=page, page_count=PAGE_SIZE, sort="date", sort_mth="desc" if newest else "asc")
    for delay in (0.2, 2, 5, 10):
        time.sleep(delay)
        try:
            response = session.get(URL, params=params, timeout=(5, 30))
            if response.status_code == 429 or response.status_code >= 500:
                continue
            if response.status_code != 200:
                raise RuntimeError(f"HTTP {response.status_code}")
            result = response.json()
        except requests.RequestException:
            # Requests errors can contain the full URL including the API key.
            continue
        status = result.get("status")
        if status in ("000", "013"):
            return result
        if status == "020" and isinstance(session, Metered):
            session.block()
            raise Exhausted("OpenDART 오류 코드 020")
        if status not in ("800", "900"):
            raise RuntimeError(f"OpenDART 오류 코드 {status}")
    raise RuntimeError(f"{day} {page}페이지 조회 재시도 소진")


def collect_day(session, key, day):
    stamp = day.strftime("%Y%m%d")
    rows = {}
    page = 1
    while True:
        result = fetch(session, key, stamp, page)
        if page == 1 and result["status"] == "013":
            return []
        if page == 1:
            total = int(result["total_count"])
            pages = (total + PAGE_SIZE - 1) // PAGE_SIZE
        if (result["status"] != "000" or int(result["page_no"]) != page
                or int(result["total_count"]) != total or int(result["total_page"]) != pages
                or not 1 <= page <= pages):
            raise RuntimeError(f"{day} 페이지 정보 불일치")
        for row in result["list"]:
            number = row["rcept_no"]
            if not number or number in rows or row["rcept_dt"] != stamp:
                raise RuntimeError(f"{day} 접수번호 중복 또는 날짜 오류")
            rows[number] = row
        if page == pages:
            if len(rows) != total:
                raise RuntimeError(f"{day} 접수번호 수 불일치 {len(rows)}/{total}")
            return list(rows.values())
        page += 1


def save_filings(db, day, rows, *, realtime=False):
    """Called in the same transaction as either a partial page or a complete day."""
    db.execute("""
        INSERT INTO disclosure.filings
            (source, filing_id, corp_code, corp_name, stock_code, market, report_name,
             filer_name, receipt_date, remarks, source_url, raw_data, archive_request_mode)
        SELECT 'DART', r->>'rcept_no', r->>'corp_code', r->>'corp_name',
               nullif(trim(r->>'stock_code'), ''), r->>'corp_cls', r->>'report_nm',
               r->>'flr_nm', %s, r->>'rm',
               'https://dart.fss.or.kr/dsaf001/main.do?rcpNo=' || (r->>'rcept_no'), r, %s
        FROM jsonb_array_elements(%s) AS r
        ON CONFLICT (source, filing_id) DO UPDATE SET
            corp_code=excluded.corp_code, corp_name=excluded.corp_name,
            stock_code=excluded.stock_code, market=excluded.market,
            report_name=excluded.report_name, filer_name=excluded.filer_name,
            remarks=excluded.remarks, raw_data=excluded.raw_data
        WHERE disclosure.filings.raw_data IS DISTINCT FROM excluded.raw_data
    """, (day, "REALTIME" if realtime else "BACKFILL", Jsonb(rows)))
    if not realtime:
        return
    db.execute("""
        UPDATE disclosure.filings f SET archive_request_mode='REALTIME'
        WHERE f.source='DART' AND f.filing_id=ANY(%s) AND f.archive_request_mode IS NULL
          AND NOT EXISTS (SELECT FROM disclosure.documents d
                          WHERE d.source=f.source AND d.filing_id=f.filing_id)
    """, ([r['rcept_no'] for r in rows],))


def save_day(db, day, rows):
    with db.transaction():
        save_filings(db, day, rows)
        # Keep receipts seen only intraday, but never let them mask a missing ID.
        count, matched = db.execute("""
            SELECT count(*), count(*) FILTER (WHERE filing_id=ANY(%s::text[]))
            FROM disclosure.filings WHERE source='DART' AND receipt_date=%s
        """, ([row['rcept_no'] for row in rows], day)).fetchone()
        if matched != len(rows):
            raise RuntimeError(f"{day} DB 건수 불일치 {matched}/{len(rows)}")
        db.execute("""
            INSERT INTO disclosure.crawl_progress (source, receipt_date, total_count)
            VALUES ('DART', %s, %s) ON CONFLICT (source, receipt_date)
            DO UPDATE SET total_count=excluded.total_count, completed_at=now()
        """, (day, count))
    return count


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--as-of", type=date.fromisoformat,
                        default=datetime.now(ZoneInfo("Asia/Seoul")).date())
    parser.add_argument("--refresh", action="store_true")
    args = parser.parse_args()
    end = args.as_of
    if end > datetime.now(ZoneInfo("Asia/Seoul")).date():
        parser.error("오늘 이후를 종료 경계로 지정할 수 없습니다.")
    start = year_before(end)
    key = api_key()
    with database() as db, requests.Session() as session:
        db.execute((HERE / "schema.sql").read_text())
        session = Metered(db, session)
        done = dict(db.execute("""
            SELECT p.receipt_date, p.total_count
            FROM disclosure.crawl_progress p LEFT JOIN disclosure.filings f
                USING (source, receipt_date)
            WHERE p.source='DART' AND p.receipt_date >= %s AND p.receipt_date < %s
            GROUP BY p.receipt_date, p.total_count HAVING count(f.filing_id)=p.total_count
        """, (start, end)))
        for offset in range((end - start).days):
            day = start + timedelta(days=offset)
            if day in done and not args.refresh:
                continue
            rows = collect_day(session, key, day)
            done[day] = save_day(db, day, rows)
            print(day, len(rows), flush=True)
        print(f"{start} ~ {end - timedelta(days=1)} | {len(done)}일 {sum(done.values()):,}건")


if __name__ == "__main__":
    main()
