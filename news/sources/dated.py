"""Dated press lists for outlets with per-day pagination."""
import re
from datetime import datetime, timezone, timedelta
from urllib.parse import urljoin

from lxml.html import fromstring
from news.publication import listing, precision
from news.sources.archive import headlines
from news.classification.sections import listing_label

KST = timezone(timedelta(hours=9))
DATED = {
    "연합뉴스TV": tuple("/news?ct=" + ct + "&d={day:%Y%m%d}&pageNo={page}"
                     for ct in ("3", "11", "6", "2", "4", "7")),
    "더팩트": ("/list/all?page={page}&sdate={day:%Y%m%d}&mode=",),
    "한국경제TV": tuple(
        "/NewsCenter/News/NewsList?subMenu=" + section +
        "&StartDate={day:%Y-%m-%d}&currentIndex={offset}"
        for section in ("stock&menuSeq=460", "economy&menuSeq=529", "finance&menuSeq=86250", "init&menuSeq=902", "international&menuSeq=587")
    ),
}


def rows(name, origin, data, *, times=None):
    if name == "연합뉴스TV":
        for link, heading, stamp in headlines(name, data):
            url = urljoin(origin, link.get("href"))
            if url.startswith(origin + "/"):
                raw = stamp.text_content().strip()
                yield listing(heading.text_content().strip(),
                              datetime.fromisoformat(raw).replace(tzinfo=KST), url,
                              times, 'LISTING', precision(raw))
        return
    doc = fromstring(data.decode("utf8", "replace"))
    if name == "더팩트":
        items = doc.xpath('//li/a[contains(@href,"/read/")][../span]')
    else:
        items = doc.xpath('//a[p[@class="title-text"]/span[@class="date"]]')
    for item in items:
        if name == "더팩트":
            title = item.text_content()
            stamp = item.getparent().findtext("span")
        else:
            title = "".join(item.xpath('./p[@class="title-text"]/text()'))
            stamp = item.xpath('string(./p/span[@class="date"])')
        try:
            dt = datetime.fromisoformat(stamp.strip().replace(".", "-")).replace(tzinfo=KST)
        except ValueError:
            continue
        url = urljoin(origin, item.get("href"))
        if url.startswith(origin + "/") and title.strip():
            yield listing(title.strip(), dt, url, times, 'LISTING', precision(stamp))


def dated_entries(site, name, days, *, since=None, hints=None, times=None):
    for day in sorted(days, reverse=True):
        for pattern in DATED[name]:
            seen = set()
            for page in range(1, 101):
                path = pattern.format(day=day, page=page, offset=20*(page-1))
                data = site.get(site.origin + path)
                entries = [(t,s,u) for t,s,u in rows(name,site.origin,data,times=times)
                           if s.date() == day and u not in seen]
                if not entries:
                    break
                for title, stamp, url in entries:
                    seen.add(url)
                    if hints is not None:
                        label = listing_label(name, path)
                        if label:
                            hints[url] = label
                    yield title, stamp, url
                if since and min(entry[1] for entry in entries) < since:
                    break
                if name == "한국경제TV":
                    if f"currentIndex={page*20}".encode() not in data:
                        break
                elif name == "연합뉴스TV":
                    if f"pageNo={page+1}&".encode() not in data:
                        break
                elif not re.search(rb'page=' + str(page+1).encode() + rb'&', data):
                    break
