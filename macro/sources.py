"""Public releases and historic time series. All amounts use Decimal."""
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
import json
import re
from urllib.parse import urljoin

from lxml import etree, html


BOK = "https://www.bok.or.kr/portal/singl/baseRate/list.do?dataSeCd=01&menuNo=200643"
FED = "https://www.federalreserve.gov/monetarypolicy/openmarket.htm"
H10 = "https://www.federalreserve.gov/releases/h10/hist/dat00_ko.htm"
EIA = "https://www.eia.gov/dnav/pet/hist/rwtcd.htm"
TREASURY = ("https://home.treasury.gov/resource-center/data-chart-center/interest-rates"
            "/pages/xml?data=daily_treasury_yield_curve&field_tdr_date_value=")
BLS = "https://api.bls.gov/publicAPI/v1/timeseries/data/"
SERIES = {"CUUR0000SA0": ("US_CPI", "1982-84=100"), "LNS14000000": ("US_UNEMPLOYMENT", "%")}
MOT = "https://www.motir.go.kr/kor/article/ATCL3f49a5a8c"


@dataclass(frozen=True)
class Point:
    code: str
    day: date
    value: Decimal | None
    unit: str
    source: str
    url: str
    frequency: str = "D"
    upper: Decimal | None = None
    effective: date | None = None
    report: date | None = None

    @property
    def status(self):
        if self.value is None:
            return "unavailable"
        return "in_effect" if self.effective else "observed"


def month_shift(d, n):
    year, month = divmod(d.year * 12 + d.month - 1 + n, 12)
    return date(year, month + 1, 1)


def document(raw):
    return html.fromstring(raw.decode("utf-8-sig", errors="replace"))


def cells(row):
    return [" ".join(c.text_content().split()) for c in row.xpath("./th|./td")]


def bok_changes(raw):
    for tr in document(raw).xpath("//tr[td]"):
        year, md, level = cells(tr)
        yield datetime.strptime(year + md, "%Y%m월 %d일").date(), Decimal(level), None


def fed_changes(raw):
    for table in document(raw).xpath("//table"):
        year = table.xpath("string(preceding::h4[1])").strip()
        if not year.isdigit() or int(year) < 2008:
            continue
        for tr in table.xpath(".//tr[td]"):
            md, _, _, level = cells(tr)
            day = datetime.strptime(year + " " + md.rstrip("*"), "%Y %B %d").date()
            bounds = level.replace("–", "-").split("-")
            yield day, Decimal(bounds[0]), Decimal(bounds[-1])


def policy(code, name, url, changes, start, stop):
    # Produce daily levels from effective dates, including the pre-window rate.
    changes = sorted(changes)
    if not changes or changes[0][0] > start:
        raise ValueError(f"{code}: no starting rate")
    i = 0
    day = start
    while day < stop:
        while i + 1 < len(changes) and changes[i+1][0] <= day:
            i += 1
        effective, level, upper = changes[i]
        yield Point(code, day, level, "%", name, url, upper=upper, effective=effective)
        day += timedelta(days=1)


def exchange_rates(raw):
    doc = document(raw)
    if "South Korean Won" not in doc.text_content():
        raise ValueError("unexpected H.10 currency")
    for tr in doc.xpath("//tr[th and td]"):
        stamp, rate = cells(tr)
        if rate not in ("ND", ""):
            yield Point("USD_KRW", datetime.strptime(stamp, "%d-%b-%y").date(),
                        Decimal(rate), "KRW/USD", "Federal Reserve H.10", H10)


def yields(raw, year):
    root = etree.fromstring(raw, etree.XMLParser(resolve_entities=False, no_network=True))
    for record in root.findall(".//{*}properties"):
        day = date.fromisoformat(record.findtext("{*}NEW_DATE")[:10])
        if day.year != year:
            raise ValueError("Treasury feed returned the wrong year")
        rate = record.findtext("{*}BC_10YEAR")
        if rate:
            yield Point("US_TREASURY_10Y", day, Decimal(rate), "%",
                        "US Treasury", TREASURY + str(year))


def oil(raw):
    doc = document(raw)
    if "WTI Spot Price" not in doc.text_content():
        raise ValueError("unexpected EIA series")
    for tr in doc.xpath('//tr[td[@class="B6"]]'):
        stamp, *week = cells(tr)
        monday = datetime.strptime(stamp.split(" to ")[0].replace("- ", "-"), "%Y %b-%d").date()
        if monday.weekday() != 0 or len(week) != 5:
            raise ValueError("unexpected WTI week layout")
        for offset, spot in enumerate(week):
            # A blank holiday cell must not move later prices to the left.
            if spot not in ("", "-", "--", "NA", "W"):
                yield Point("WTI_SPOT", monday + timedelta(days=offset), Decimal(spot),
                            "USD/barrel", "EIA Cushing FOB", EIA)


def bls(raw):
    payload = json.loads(raw)
    if payload.get("status") != "REQUEST_SUCCEEDED":
        raise ValueError(f"BLS: {payload.get('message')}")
    for series in payload["Results"]["series"]:
        sid = series["seriesID"]
        code, unit = SERIES[sid]
        for item in series["data"]:
            if item["period"] == "M13":  # Annual average, not December.
                continue
            day = date(int(item["year"]), int(item["period"][1:]), 1)
            value = None if item["value"] == "-" else Decimal(item["value"])
            yield Point(code, day, value, unit, "BLS " + sid, BLS + sid, frequency="M")


def chip_row(text, month):
    """Read the 13 monthly columns, excluding the preceding full-year total."""
    flat = " ".join(text.split())
    header = " ".join(f"{month_shift(month, n).month}월" for n in range(-12, 1))
    if "품목별 수출 추이" not in flat or "백만 달러" not in flat or header not in flat:
        return None
    part = flat.split(header, 1)[1]
    found = re.search(r"반\s*도\s*체\s+([\d, ]+)\(", part)
    if not found:
        return None
    amounts = found[1].split()
    if len(amounts) != 14 or not all(re.fullmatch(r"\d{1,3}(?:,\d{3})+", n) for n in amounts):
        raise ValueError(f"unexpected semiconductor row for {month}: {amounts}")
    return [Decimal(n.replace(",", "")) for n in amounts[1:]]


def chip_report(raw, month, published, url):
    import pypdfium2 as pdf

    with pdf.PdfDocument(raw) as doc:
        for page_no, page in enumerate(doc, 1):
            text = page.get_textpage().get_text_range()
            amounts = chip_row(text, month)
            if amounts:
                return [Point("KR_CHIP_EXPORTS", month_shift(month, i - 12), value,
                              "USD million", "MOTIR", f"{url}#page={page_no}", "M",
                              report=published) for i, value in enumerate(amounts)]
    raise ValueError(f"No monthly semiconductor export table in {url}")


def exports(fetch, first, last):
    # One November release covers the preceding December through November.
    # Prefer a later report where the statistical annexes overlap.
    reports = {}
    for keyword in ("수출입 동향", "수출입동향"):
        for page in range(1, 6):
            url = (f"{MOT}?searchCondition=1&searchKeyword={keyword}"
                   f"&rowPageC=100&pageIndex={page}")
            rows = document(fetch(url)).xpath("//tr[td]")
            if not rows:
                break
            for tr in rows:
                links = tr.xpath('.//a[contains(@href,"/view")]')
                if not links:
                    continue
                link = links[0]
                title = "".join(link.text_content().split())
                if not re.fullmatch(r"(?:\d{2,4}년)?\d{1,2}월(?:및(?:상반기|연간))?수출입동향", title):
                    continue
                pub = re.search(r"\d{4}-\d{2}-\d{2}", tr.text_content())
                if not pub:
                    continue
                published = date.fromisoformat(pub[0])
                month = month_shift(published, -1)
                if f"{month.month}월" in title:
                    reports[month] = (published, urljoin(MOT, link.get("href").split("?")[0]))
            if len(rows) < 100 or (reports and min(reports) <= month_shift(first, 11)):
                break
        if last in reports and all(date(y, 11, 1) in reports for y in range(first.year+1, last.year+1)):
            break
    result = {}
    while last >= first:
        options = [d for d in reports if last <= d <= month_shift(last, 12)]
        if not options:
            raise ValueError(f"No official export report covering {last}")
        month = next((d for d in options if d.month == 11), min(options))
        published, url = reports[month]
        doc = document(fetch(url))
        links = [a.get("href") for a in doc.xpath('//a[starts-with(@href,"/attach/down/")]')
                 if ".pdf" in a.text_content().lower() and "수출입" in a.text_content()]
        if not links:
            raise ValueError(f"Missing export PDF at {url}")
        pdf_url = urljoin(url, links[0])
        points = chip_report(fetch(pdf_url), month, published, pdf_url)
        for point in points:
            if first <= point.day <= last:
                result.setdefault(point.day, point)
        last = month_shift(points[0].day, -1)
    return result.values()
