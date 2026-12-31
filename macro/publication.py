"""Read release times from published documents, never from a recurring schedule."""
from datetime import datetime, timedelta
from decimal import Decimal
from email.utils import parsedate_to_datetime
import html
import json
import re
from zoneinfo import ZoneInfo

from lxml import etree

from .sources import document, month_shift


KST = ZoneInfo("Asia/Seoul")
EASTERN = ZoneInfo("America/New_York")
BOK_RSS = ("https://www.bok.or.kr/portal/bbs/P0000559/news.rss"
           "?menuNo=200690&searchCnd=1&searchWrd=")
FED_NEWS = "https://www.federalreserve.gov/json/ne-press.json"
BLS_RELEASES = {
    "US_CPI": ("cpi", "CONSUMER PRICE INDEX"),
    "US_UNEMPLOYMENT": ("empsit", "THE EMPLOYMENT SITUATION"),
}


def chip_time(raw, month):
    import pypdfium2 as pdf

    with pdf.PdfDocument(raw) as doc:
        page = doc[0]
        header = "".join(page.get_textpage().get_text_bounded().split())[:150]
    match = re.search(r"보도(?:시점|일시)(\d{4})\.(\d+)\.(\d+)\.\(.?\)(\d{1,2}):(\d\d)", header)
    if match:
        stamp = datetime(*map(int, match.groups()), tzinfo=KST)
        if month_shift(stamp.date(), -1) == month:
            return stamp
    return None


def bok_time(fetch, point):
    for keyword in ("통화정책방향", "기준금리"):
        root = etree.fromstring(fetch(BOK_RSS + keyword),
                                etree.XMLParser(resolve_entities=False, no_network=True))
        for item in root.findall(".//item"):
            stamp = parsedate_to_datetime(item.findtext("pubDate"))
            if stamp.utcoffset() is None:
                continue
            stamp = stamp.astimezone(KST)
            if (point.effective - stamp.date()).days not in (0, 1):
                continue
            text = html.unescape(item.findtext("description") or "")
            if not text:
                continue
            body = "".join(document(text.encode()).text_content().split())
            rate = re.search(r"에서(\d+(?:\.\d+)?)%", body)
            if rate and Decimal(rate[1]) == point.value:
                return stamp
    return None


def fed_time(fetch, point):
    for item in json.loads(fetch(FED_NEWS)):
        if item.get("t") != "Federal Reserve issues FOMC statement" or ":" not in item["d"]:
            continue
        stamp = datetime.strptime(item["d"], "%m/%d/%Y %I:%M:%S %p").replace(tzinfo=EASTERN)
        if stamp.date() + timedelta(days=1) == point.effective:
            return stamp
    return None


def find_time(fetch, point):
    if point.code == "KR_BASE_RATE":
        return bok_time(fetch, point)
    if point.code == "US_POLICY_RATE":
        return fed_time(fetch, point)
    # The latest BLS bulletin can be a different month during catch-up.
    name, title = BLS_RELEASES[point.code]
    doc = document(fetch(f"https://www.bls.gov/news.release/{name}.nr0.htm"))
    text = " ".join(doc.text_content().split())
    subject = title + r"[\s\-–—,:]+" + point.day.strftime("%B %Y")
    embargo = re.search(
        r"embargoed until\s+(?:USDL-[\d-]+\s+)?(\d+:\d+)\s+(a|p)\.m\. "
        r"\((E[DS]?T)\) (?:[A-Za-z]+, )?([A-Za-z]+ \d{1,2}, \d{4})", text, re.I)
    if not embargo or not re.search(subject, text, re.I):
        return None
    stamp = datetime.strptime(f"{embargo[4]} {embargo[1]} {embargo[2]}m",
                              "%B %d, %Y %I:%M %p").replace(tzinfo=EASTERN)
    if month_shift(stamp.date(), 0) > point.day and embargo[3].upper() in ("ET", stamp.tzname()):
        return stamp
    return None
