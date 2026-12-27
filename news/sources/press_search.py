"""Search public publisher indexes for missing articles only."""
import re
from difflib import SequenceMatcher
from urllib.parse import quote
from lxml.html import fromstring

SEARCH = {
    "매일경제": ("www.mk.co.kr", "/search?word="),
    "한국경제": ("search.hankyung.com", "/search/news?query="),
}


def queries(title):
    clean = re.sub(r"\[[^\]]*\]", " ", title)
    tokens = re.findall(r"[가-힣a-zA-Z0-9]+", clean)
    if len(tokens) >= 2:
        yield " ".join(tokens[:6])
    if len(tokens) > 3:
        yield " ".join(sorted(tokens, key=len, reverse=True)[:3])


def results(data, name, origin, day):
    doc = fromstring(data.decode("utf8", "replace"))
    for link in doc.xpath('//li//a[@href]'):
        url = link.get("href")
        path = "/news/" if name == "매일경제" else "/article/"
        if not url.startswith(origin + path):
            continue
        row = link.xpath("ancestor::li[1]")[0]
        if day.isoformat() not in row.text_content().replace(".", "-"):
            continue
        if name == "매일경제":
            titles = link.xpath('.//h3[@class="news_ttl"]')
            if not titles:
                continue
            link = titles[0]
        yield link.text_content().strip(), url


def lookup(search, site, name, title, day, normalize):
    key = normalize(title)
    for q in dict.fromkeys(queries(title)):
        if len(q) < 5:
            continue
        data = search.get(search.origin + SEARCH[name][1] + quote(q))
        matches = {url for heading, url in results(data, name, site.origin, day)
                   if SequenceMatcher(None, key, normalize(heading)).ratio() >= .77}
        if matches:
            return matches
    return set()
