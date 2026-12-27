"""Backfill old rows from the publisher's dated public section lists."""
import html
import json
from datetime import datetime

from lxml.html import fromstring


SECTIONS = (16100, 12100, 11000, 12200, 14000, 13200)


def editions(site, dates):
    for day in sorted(dates, reverse=True):
        for code in SECTIONS:
            for page in range(1, 11):
                endpoint = (f"/article/MoreList?categoryCode={code}&page={page}"
                            f"&pagesize=100&date={day:%Y%m%d}")
                entries = json.loads(site.get(site.origin + endpoint))
                for row in entries:
                    if datetime.strptime(row["ConfirmDateFormat03"], "%Y.%m.%d").date() != day:
                        continue
                    url = (f"{site.origin}/News/Read?newsId={row['NEWS_ID']}"
                           f"&mediaCodeNo={row['MediaCodeNo']}")
                    title = html.unescape(row.get("HEADLINE_HTML_DEL") or row["headline"])
                    yield title, day, url, row.get("BODY_HTML")
                if not entries or page * 100 >= int(entries[0]["TotalCnt"]):
                    break


def body_text(markup):
    if not markup:
        return None
    doc = fromstring("<div>" + markup + "</div>")
    for node in doc.xpath(".//script|.//style|.//iframe|.//noscript|.//form"):
        node.drop_tree()
    for br in doc.xpath(".//br|.//p"):
        br.tail = "\n" + (br.tail or "")
    return "\n".join(line.strip() for line in doc.text_content().splitlines() if line.strip())
