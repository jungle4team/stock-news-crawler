"""Discover and store full-text articles independently of the stock-mapping feed."""
import re
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from urllib.parse import urljoin

import requests
from lxml import etree
from lxml.html import fromstring
from psycopg.types.json import Jsonb

from news.classification.categories import category_for, LEGACY_GROUP
from news.sources.dated import DATED, dated_entries
from news.sources.archive import SECTIONS, headlines
from news.bodies import (ARTICLE_PATHS, FEEDS, KST, Publisher, article_element, check_text,
                    extract, feed_entries, news1_text, normalize)

from news.classification.sections import DEDICATED, EXTRA_FEEDS, EXTRA_LISTS, article_section, listing_label, published_time

ERRORS = (requests.RequestException, ValueError, PermissionError, etree.LxmlError)


def listings(site, name, now, hints=None):
    def tagged(path, rows):
        label = listing_label(name, path)
        for row in rows:
            if hints is not None and label:
                hints.setdefault(row[2], label)
            yield row

    if name in DATED:
        cutoff = now - timedelta(days=1)
        for item in dated_entries(site, name, [now.date(), cutoff.date()], since=cutoff, hints=hints):
            if name != "더팩트" or re.match(r"https://news[.]tf[.]co[.]kr/read/(economy|world|ptoday|entertain|it|science|culture)/", item[2]):
                yield item
        return
    paths = FEEDS[name][1:]
    if name == "중앙일보":
        paths = [(now-timedelta(days=i)).strftime("/sitemap/articles/%Y/%Y%m%d/") for i in (0,1)]
    if name == "뉴스1":
        paths = paths[1:4]
    for path in [*paths, *EXTRA_FEEDS.get(name, {})]:
        try:
            yield from tagged(path, feed_entries(site.get(site.origin + path)))
        except ERRORS as exc:
            print(name, "feed", path, repr(exc)[:100], flush=True)
    if not paths or name in EXTRA_LISTS:
        patterns = [] if paths else SECTIONS[name]
        if name == "디지털데일리":
            patterns = ["/economy?page={}", "/industry?page={}", "/finance?page={}"]
        for pattern in [*patterns, *EXTRA_LISTS.get(name, {})]:
            previous = None
            for number in range(1, 101):
                try:
                    page = site.get(site.origin + pattern.format(number))
                except ERRORS as exc:
                    print(name, "list", pattern, repr(exc)[:100], flush=True)
                    if site.stopped:
                        return
                    break
                rows = list(section_rows(site, name, page, now))
                if not rows or rows == previous:
                    break
                yield from tagged(pattern, rows)
                if "{}" not in pattern or min(r[1] for r in rows) < now - timedelta(days=1):
                    break
                previous = rows


def section_rows(site, name, page, now):
    for link, title, stamp in headlines(name, page):
        raw = stamp.text_content()
        if name == "연합뉴스":
            year = re.search(r"/AKR(\d{4})(\d{2})", link.get("href"))
            if not year:
                continue
            rollover = year[2] == "12" and raw.strip().startswith("01-")
            raw = f"{int(year[1])+rollover}-{raw.strip()}"
            link.set("href", link.get("href").split("?")[0])
        match = re.search(r"(\d{4}[.-]\d{2}[.-]\d{2}).*?(\d{2}:\d{2})",
                          raw, re.S)
        if name == "데일리안" and not match and "전" in stamp.text_content():
            yield title.text_content().strip(), now, urljoin(site.origin, link.get("href"))
        if match:
            date = datetime.fromisoformat(match[1].replace(".", "-") + "T" + match[2])
            yield (title.text_content().strip(), date.replace(tzinfo=KST),
                   urljoin(site.origin, link.get("href")))


def enqueue(db, site, name, now):
    entries = {}
    hints = {}
    for title, stamp, url in listings(site, name, now, hints):
        if not url.startswith(site.origin + "/") or not now-timedelta(days=1) <= stamp <= now:
            continue
        key = normalize(title)
        entries[url] = (url, name, title, key, stamp)
    if entries:
        with db.transaction(), db.cursor() as cur:
            # A URL seen in a mixed feed may later appear on a dedicated desk.
            cur.executemany("""INSERT INTO news.publisher_queue AS queue
                     (url,publisher,title,title_key,published_at,listing_section)
                     VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (url) DO UPDATE
                     SET next_try=now(),status='pending',attempts=0,
                         listing_section=EXCLUDED.listing_section
                     WHERE queue.article_id IS NULL AND queue.publisher=EXCLUDED.publisher AND (
                        (queue.status='no_section_match' AND (%s OR EXCLUDED.listing_section IS NOT NULL))
                        OR (queue.status='pending' AND queue.listing_section IS NULL
                            AND EXCLUDED.listing_section IS NOT NULL))""",
                            [(*row, hints.get(row[0]), name in DEDICATED) for row in entries.values()])
            # Reuse a known listing without fetching an already saved article.
            cur.executemany("""UPDATE news.news_articles SET original_category=%s,category=%s
                WHERE content_url=%s AND publisher=%s AND original_category IS NULL
                  AND category IS NULL""", [
                (label,category_for(label),url,name) for url,label in hints.items()
                if url in entries and category_for(label)])
    return len(entries)


def read_article(data, publisher, title):
    # Confirm the fetched document is the headline we queued, not a login or error page.
    doc = fromstring(data.decode("utf8", "replace"))
    headers = doc.xpath('//meta[@property="og:title"]/@content|//title/text()|//h1//text()')
    key = normalize(title)
    if publisher == "더팩트" and title.endswith(".."):
        full = doc.xpath('//meta[@property="og:title"]/@content')
        if full and len(key) >= 15 and normalize(full[0]).startswith(key):
            key = normalize(full[0])
    if not key or not any(key in normalize(h) for h in headers):
        return None
    if re.search(rb'"isAccessibleForFree"\s*:\s*"?false', data, re.I):
        return None
    if publisher == "뉴스1":
        body = news1_text(data)
    else:
        body = extract(data, favor_precision=True, include_comments=False, include_tables=True)
    if not check_text(body, None, direct=True) and publisher in ARTICLE_PATHS:
        body = article_element(data, publisher)
    return check_text(body, None, direct=True)


def store_article(db, name, url, title, stamp, body, section):
    with db.transaction():
        # Preserve existing IDs and candidate FKs when repairing a legacy listing.
        prior = db.execute("""SELECT id,title,summary,content_url,content FROM news.news_articles
            WHERE content_url=%s OR (publisher=%s AND source='NAVER'
            AND published_at BETWEEN %s AND %s)""",
            (url, name, stamp-timedelta(hours=1), stamp+timedelta(hours=1))).fetchall()
        ids = [i for i, _, _, link, text in prior if link == url and text]
        matches = [i for i, old, summary, _, text in prior if not text
                   and normalize(old) == normalize(title) and check_text(body, summary)]
        if ids:
            article_id = min(ids)
        elif len(matches) == 1:
            article_id = matches[0]
            db.execute("""UPDATE news.news_articles SET content=%s, content_url=%s,
                content_status='saved',content_checked_at=now(),content_fetched_at=now()
                WHERE id=%s AND content IS NULL""", (body,url,article_id))
        else:
            article_id = db.execute("""INSERT INTO news.news_articles
                (source,external_id,title,publisher,url,published_at,raw_data,
                 content,content_url,content_status,content_checked_at,content_fetched_at)
                VALUES ('PUBLISHER',%s,%s,%s,%s,%s,%s,%s,%s,'saved',now(),now())
                ON CONFLICT (source,external_id) DO UPDATE SET crawled_at=now() RETURNING id""",
                (url,title,name,url,stamp,Jsonb(dict(title=title,url=url,section=section,published_at=stamp.isoformat())),
                 body,url)).fetchone()[0]
        if section != LEGACY_GROUP:
            db.execute("""UPDATE news.news_articles
                SET original_category=COALESCE(original_category,%s),
                    category=COALESCE(category,%s)
                WHERE id=%s AND (original_category IS NULL OR category IS NULL)""",
                (section, category_for(section), article_id))
        db.execute("""UPDATE news.publisher_queue SET article_id=%s,status='saved',
            attempts=attempts+1,next_try=NULL WHERE url=%s""", (article_id,url))


def recover_section(name, url, title, content, data):
    # A legacy publisher URL can redirect or be reused. Verify the article first.
    section = article_section(name, url, data)
    if not category_for(section):
        return None
    doc = fromstring(data.decode("utf8", "replace"))
    titles = doc.xpath('//meta[@property="og:title"]/@content|//title/text()|//h1//text()')
    key = normalize(title)
    if len(key) >= 8 and any(key in normalize(t) for t in titles):
        return section
    body = normalize(content)
    visible = normalize(doc.text_content())
    if len(body) >= 100 and any(body[i:i+80] in visible for i in range(0, len(body)-79, 80)):
        return section
    return None


def recover_categories(db, site, name, limit=4):
    records = db.execute("""SELECT id,content_url,title,content FROM news.news_articles
        WHERE publisher=%s AND category IS NULL AND original_category IS NULL
          AND category_checked_at IS NULL AND content IS NOT NULL AND content_url IS NOT NULL
        ORDER BY published_at DESC LIMIT %s""", (name,limit)).fetchall()
    filled = 0
    for article_id, url, title, content in records:
        if site.stopped:
            break
        try:
            label = recover_section(name, url, title, content, site.get(url))
        except ERRORS:
            label = None
        result = db.execute("""UPDATE news.news_articles
              SET original_category=%s,category=%s,category_checked_at=now()
              WHERE id=%s AND category IS NULL AND original_category IS NULL""",
              (label, category_for(label), article_id))
        if label:
            filled += result.rowcount
    return filled


def process_outlet(connect, name, *, drain=False):
    site = Publisher(FEEDS[name][0])
    counts = Counter()
    try:
        site.load_rules()
        with connect() as db:
            try:
                found = None if drain else enqueue(db, site, name, datetime.now(KST))
            except ERRORS as exc:
                print(name, "listing unavailable", repr(exc)[:100], flush=True)
                if site.stopped:
                    return
                found = None
            jobs = db.execute("""SELECT url,title,published_at,listing_section FROM news.publisher_queue
                WHERE publisher=%s AND article_id IS NULL AND next_try<=now()
                ORDER BY published_at DESC, next_try LIMIT %s""", (name, 100 if drain else 40)).fetchall()
            for url, title, stamp, hint in jobs:
                try:
                    data = site.get(url)
                    section = article_section(name, url, data, hint)
                    if name == "데일리안":
                        stamp = published_time(data, stamp)
                    if not section:
                        counts["no_section_match"] += 1
                        db.execute("""UPDATE news.publisher_queue SET status='no_section_match',
                            attempts=attempts+1,next_try=NULL WHERE url=%s""", (url,))
                        continue
                    body = read_article(data, name, title)
                    if body:
                        store_article(db, name, url, title, stamp, body, section)
                        counts["saved"] += 1
                        continue
                    status = "unverified"
                except ERRORS as exc:
                    status = "blocked" if site.stopped or isinstance(exc, PermissionError) else "request_error"
                counts[status] += 1
                db.execute("""UPDATE news.publisher_queue SET status=%s,attempts=attempts+1,
                    next_try=CASE WHEN attempts < 2 THEN now()+interval '30 minutes' END
                    WHERE url=%s""", (status,url))
                if site.stopped:
                    break
            if not drain and not site.stopped:
                recovered = recover_categories(db, site, name)
                if recovered:
                    counts["categories_recovered"] = recovered
            if jobs or not found or counts:
                print(name, "eligible", found, dict(counts), flush=True)
    except ERRORS as exc:
        print(name, "publisher error", repr(exc)[:100], flush=True)
    finally:
        site.session.close()


def collect_direct(db, connect, *, drain=False):
    names = list(FEEDS)
    if drain:
        names = [row[0] for row in db.execute("""SELECT DISTINCT publisher
            FROM news.publisher_queue WHERE article_id IS NULL AND next_try<=now()""")
                 if row[0] in FEEDS]
    with ThreadPoolExecutor(max_workers=16) as pool:
        tasks = [pool.submit(process_outlet, connect, name, drain=drain)
                 for name in names]
        for task in tasks:
            task.result()
    print("publisher queue", db.execute("""SELECT status,count(*) FROM news.publisher_queue
          GROUP BY status""").fetchall(), flush=True)
