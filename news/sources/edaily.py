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


def remove_widgets(node):
    """The HTML edition and the article page share these inline ads and captions."""
    for child in node.xpath('.//div[@id or @class] | .//td[@class]'):
        if (child.get("id") in {"view_ad01", "view_ad02"}
                or {"gg_textshow", "view_ad02"}.intersection(child.classes)
                or (child.tag == "td" and "caption" in child.classes)):
            child.drop_tree()  # The next paragraph can be the element's tail.


def body_text(markup):
    if not markup:
        return None
    doc = fromstring("<div>" + markup + "</div>")
    remove_widgets(doc)
    for node in doc.xpath(".//script|.//style|.//iframe|.//noscript|.//form"):
        node.drop_tree()
    for br in doc.xpath(".//br|.//p"):
        br.tail = "\n" + (br.tail or "")
    return "\n".join(line.strip() for line in doc.text_content().splitlines() if line.strip())
