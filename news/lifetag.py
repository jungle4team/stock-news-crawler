"""Match FN's mixed sitemap against the publisher's separate LifeTag desks."""
import logging
import re
from datetime import date

import requests
from lxml import etree
from lxml.html import fromstring

from news.bodies import Publisher

FN = "파이낸셜뉴스"


def entries(data):
    for a in fromstring(data.decode("utf8", "replace")).xpath('//a[.//time and .//h3]'):
        path = a.get("href", "")
        if not re.fullmatch(r"/post/\d+", path):
            continue
        if a.xpath('normalize-space(.//span[@class="cate"])') not in {"실버", "건강", "라이프"}:
            continue
        title = " ".join(a.find(".//h3").text_content().split())
        try:
            day = date.fromisoformat(a.find(".//time").text_content().strip().replace(".", "-"))
        except ValueError:
            continue
        if title:
            yield day, title, path


def save(db, records):
    with db.transaction(), db.cursor() as cur:
        cur.executemany("""INSERT INTO news.fn_lifetag(day,title,path)
            VALUES (%s,%s,%s) ON CONFLICT(day,title) DO UPDATE
            SET path=excluded.path,checked_at=now()""", records)


def refresh(db, mode):
    # Shared across workers. Never hold a transaction during HTTP requests.
    if db.execute("""SELECT EXISTS(SELECT FROM news.fn_lifetag
            WHERE checked_at>now()-interval '4 minutes')""").fetchone()[0]:
        return
    site = Publisher("lifetag.fnnews.com")
    site.monitor_source = ("라이프태그", mode)
    try:
        site.load_rules()
        records = list(entries(site.get(site.origin + "/category")))
        if records:
            save(db, records)
        else:
            logging.warning("LifeTag listing empty, keeping ordinary FN handling")
    except (requests.RequestException, ValueError, PermissionError, etree.LxmlError) as exc:
        logging.warning("LifeTag listing unavailable (%s)", type(exc).__name__)
    finally:
        site.session.close()


def matches(db, title, stamp, hint):
    # A known target desk takes priority. Never infer from posting time or keywords.
    if hint or not title or not stamp:
        return False
    return db.execute("""SELECT EXISTS(SELECT FROM news.fn_lifetag
        WHERE day=%s::date AND title=%s)""", (stamp, " ".join(title.split()))).fetchone()[0]
