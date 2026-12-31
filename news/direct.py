"""Discover and store full-text articles independently of the stock-mapping feed."""
import asyncio
import re
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from urllib.parse import urljoin

import requests
from lxml import etree
from lxml.html import fromstring
from psycopg.types.json import Jsonb

from news import render
from news.article_html import access_restricted
from news.publication import listing, precision
from news import telemetry, failures, lifetag
from news.classification.categories import category_for, LEGACY_GROUP
from news.sources.dated import DATED, dated_entries
from news.sources.archive import SECTIONS, headlines
from news.bodies import (ARTICLE_PATHS, SCOPED_BODIES, FEEDS, KST, RESTRICTED_TEXT, Publisher, article_element, check_text,
                    extract, feed_entries, matches_listing, news1_text, normalize)

from news.classification.sections import DEDICATED, EXTRA_FEEDS, EXTRA_LISTS, article_section, listing_label, published_time

ERRORS = (requests.RequestException, ValueError, PermissionError, etree.LxmlError)


def listings(site, name, now, hints=None, times=None):
    def tagged(path, rows):
        label = listing_label(name, path)
        for row in rows:
            if hints is not None and label:
                hints.setdefault(row[2], label)
            yield row

    if name in DATED:
        cutoff = now - timedelta(days=1)
        for item in dated_entries(site, name, [now.date(), cutoff.date()], since=cutoff, hints=hints, times=times):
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
            data = site.get(site.origin + path)
            if data is not None:  # 304 does not cancel previously queued work.
                yield from tagged(path, feed_entries(data, times=times))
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
                rows = list(section_rows(site, name, page, now, times=times))
                if not rows or rows == previous:
                    break
                yield from tagged(pattern, rows)
                if "{}" not in pattern or min(r[1] for r in rows) < now - timedelta(days=1):
                    break
                previous = rows


def section_rows(site, name, page, now, *, times=None):
    for link, title, stamp in headlines(name, page):
        raw = stamp.text_content()
        source = 'LISTING'
        if name == "연합뉴스":
            source = 'LISTING_INFERRED_YEAR'
            year = re.search(r"/AKR(\d{4})(\d{2})", link.get("href"))
            if not year:
                continue
            rollover = year[2] == "12" and raw.strip().startswith("01-")
            raw = f"{int(year[1])+rollover}-{raw.strip()}"
            link.set("href", link.get("href").split("?")[0])
        match = re.search(r"(\d{4}[.-]\d{2}[.-]\d{2}).*?(\d{2}:\d{2}(?::\d{2})?)",
                          raw, re.S)
        if name == "데일리안" and not match and "전" in stamp.text_content():
            yield listing(title.text_content().strip(), now, urljoin(site.origin, link.get("href")),
                          times, 'RELATIVE', 'ESTIMATED')
        if match:
            date = datetime.fromisoformat(match[1].replace(".", "-") + "T" + match[2])
            yield listing(title.text_content().strip(), date.replace(tzinfo=KST),
                          urljoin(site.origin, link.get("href")), times, source, precision(match[2]))


def enqueue(db, site, name, now):
    entries = {}
    hints = {}
    times = {}
    for title, stamp, url in listings(site, name, now, hints, times):
        if not url.startswith(site.origin + "/") or not now-timedelta(days=1) <= stamp <= now:
            continue
        key = normalize(title)
        entries[url] = (url, name, title, key, stamp, *times.get((url, stamp), (None, None)))
    if entries:
        with db.transaction(), db.cursor() as cur:
            # A URL seen in a mixed feed may later appear on a dedicated desk.
            cur.executemany("""INSERT INTO news.publisher_queue AS queue
                     (url,publisher,title,title_key,published_at,published_at_source,
                      published_at_precision,listing_section)
                     VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (url) DO UPDATE
                     SET next_try=now(),status='pending',error=NULL,attempts=0,processed_at=NULL,reused=NULL,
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


def _page_headline(doc, listed_title):
    """Select a matching page headline in the same order for every collector."""
    key = normalize(listed_title)
    if not key:
        return None
    # Some feeds add a breaking-news tag. Only drop it for an exact match
    # to the whole page headline, never from the headline we actually store.
    plain = None
    if listed_title.startswith("[속보]"):
        plain = normalize(listed_title.removeprefix("[속보]"))
        if not plain:
            return None
    headers = doc.xpath('//meta[@property="og:title"]/@content')
    headers.extend(h.text_content() for h in doc.xpath('//h1'))
    headers.extend(doc.xpath('//title/text()'))
    for header in headers:
        headline = " ".join(header.split())
        candidate = normalize(headline)
        if key in candidate or plain == candidate:
            return headline
    return None


def read_page(data, publisher, listed_title):
    """Return the page headline and body. Only '' (not None) allows browser recovery."""
    doc = fromstring(data.decode("utf8", "replace"))
    headline = _page_headline(doc, listed_title)
    if not headline or access_restricted(data):
        return None, None
    return headline, _extract_body(data, publisher, doc)


def _extract_body(data, publisher, doc):
    if publisher in SCOPED_BODIES:
        return check_text(article_element(data, publisher, doc=doc), None, direct=True)
    if publisher == "뉴스1":
        body = news1_text(data)
    else:
        body = extract(data, favor_precision=True, include_comments=False, include_tables=True)
    text = check_text(body, None, direct=True)
    if text:
        return text
    if publisher in ARTICLE_PATHS:
        return check_text(article_element(data, publisher), None, direct=True)
    if publisher == render.OUTLET and not normalize(body or ""):
        if any(marker.encode() in data for marker in RESTRICTED_TEXT):
            return None
        return ""
    return None


def read_article(data, publisher, title):
    return read_page(data, publisher, title)[1] or None


def _existing_article(db, name, url, title, stamp, body):
    # The publisher URL identifies a PUBLISHER row. A NAVER link can be reused
    # or redirected, so verify even an already populated row before updating it.
    prior = db.execute("""SELECT id,source,title,summary,content IS NOT NULL
        FROM news.news_articles
        WHERE (source='PUBLISHER' AND external_id=%s)
           OR (source='NAVER' AND publisher=%s AND
               (content_url=%s OR (content IS NULL AND published_at BETWEEN %s AND %s)))
        ORDER BY id FOR UPDATE""",
        (url, name, url, stamp-timedelta(hours=1), stamp+timedelta(hours=1))).fetchall()
    matches = []
    for article_id, source, old_title, summary, saved in prior:
        if source == 'PUBLISHER':
            return article_id, saved
        if matches_listing(old_title, summary, title, body):
            matches.append((article_id, saved))
    return matches[0] if len(matches) == 1 else None


def store_article(db, name, url, title, stamp, body, section,
                  time_source=None, time_precision=None, *, rendered=False):
    # Record acquisition before a row lock or another DB operation can delay storage.
    collected_at = datetime.now(KST)
    with db.transaction():
        existing = _existing_article(db, name, url, title, stamp, body)
        # A listing timestamp may differ from the article page. Keep the stored
        # publication time on both the URL match and the external-ID conflict.
        if existing:
            article_id, reused = existing
            db.execute("""UPDATE news.news_articles SET content=%s,content_url=%s,
                title=CASE WHEN source='PUBLISHER' THEN %s ELSE title END,
                publisher=CASE WHEN source='PUBLISHER' THEN %s ELSE publisher END,
                published_at_source=CASE WHEN source='PUBLISHER' AND published_at=%s
                    THEN COALESCE(%s,published_at_source) ELSE published_at_source END,
                published_at_precision=CASE WHEN source='PUBLISHER' AND published_at=%s AND %s::text IS NOT NULL
                    THEN %s ELSE published_at_precision END,
                content_status='saved',content_checked_at=now(),content_fetched_at=%s
                WHERE id=%s""", (body,url,title,name,stamp,time_source,stamp,time_source,time_precision,
                                  collected_at,article_id))
        else:
            reused = False
            metadata = dict(title=title, url=url, section=section, published_at=stamp.isoformat())
            if rendered:
                metadata["renderer"] = "crawl4ai"
            article_id = db.execute("""INSERT INTO news.news_articles
                (source,external_id,title,publisher,url,published_at,raw_data,
                 published_at_source,published_at_precision,content,content_url,content_status,
                 content_checked_at,content_fetched_at)
                VALUES ('PUBLISHER',%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'saved',now(),%s)
                ON CONFLICT (source,external_id) DO UPDATE SET crawled_at=now(),
                    title=excluded.title,publisher=excluded.publisher,
                    content=excluded.content,content_url=excluded.content_url,content_status='saved',
                    content_checked_at=now(),content_fetched_at=excluded.content_fetched_at RETURNING id""",
                (url,title,name,url,stamp,Jsonb(metadata),
                 time_source,time_precision,body,url,collected_at)).fetchone()[0]
        if section != LEGACY_GROUP:
            db.execute("""UPDATE news.news_articles
                SET original_category=COALESCE(original_category,%s),
                    category=COALESCE(category,%s)
                WHERE id=%s AND (original_category IS NULL OR category IS NULL)""",
                (section, category_for(section), article_id))
        updated = db.execute("""UPDATE news.publisher_queue
            SET processed_at=clock_timestamp(),article_id=%s,status='saved',error=NULL,reused=%s,
                attempts=attempts+1,next_try=NULL
            WHERE url=%s AND article_id IS NULL""", (article_id, reused, url))
    if reused and updated.rowcount:
        telemetry.record((name, "live"), -1)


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


def record_failure(db, url, status, counts, reason=None):
    counts[status] += 1
    db.execute("""UPDATE news.publisher_queue SET processed_at=clock_timestamp(),status=%s,error=%s,attempts=attempts+1,
        next_try=CASE WHEN publisher='파이낸셜뉴스' AND %s='HTTP 404'
            THEN CASE WHEN attempts=0 THEN now()+interval '2 hours' END
            WHEN attempts < 2 THEN now()+interval '30 minutes' END
        WHERE url=%s""", (status,reason,reason,url))


def retry_empty(db, site, pending, counts):
    """Run the browser pass after this outlet's ordinary articles are saved."""
    pages = {url: record[0] for url, record in pending.items()}
    rendered = asyncio.run(render.render_batch(site, pages))
    for url, (_, title, stamp, hint, *timing) in pending.items():
        data = rendered.get(url)
        if data:
            try:
                section = article_section(render.OUTLET, url, data, hint)
                headline, body = read_page(data, render.OUTLET, title) if section else (None, None)
            except ERRORS:
                body = None
            if body:
                store_article(db, render.OUTLET, url, headline, stamp, body, section, *timing, rendered=True)
                counts["saved"] += 1
                counts["rendered"] += 1
                continue
        record_failure(db, url, "blocked" if site.stopped else "unverified", counts)


def process_outlet(connect, name, *, drain=False, browser=True, live_site=None):
    site = live_site or Publisher(FEEDS[name][0])
    site.monitor_source = (name, "live")
    counts = Counter()
    try:
        with connect() as db:
            if live_site is not None:
                # Session lock is released on close. Backfill can run between checks.
                db.execute("SELECT pg_advisory_lock_shared(34278,2)")
            site.load_rules()
            try:
                found = None if drain else enqueue(db, site, name, datetime.now(KST))
            except ERRORS as exc:
                print(name, "listing unavailable", repr(exc)[:100], flush=True)
                found = None
            if site.stopped:
                return
            limit = 100 if drain else 40
            if live_site is not None and live_site.feed:
                limit = 8  # Bound the time spent on stale URLs before the next feed check.
            jobs = db.execute("""SELECT url,title,published_at,listing_section,
                published_at_source,published_at_precision FROM news.publisher_queue
                WHERE publisher=%s AND article_id IS NULL AND next_try<=now()
                ORDER BY published_at DESC, next_try LIMIT %s""", (name, limit)).fetchall()
            if len(jobs) == limit:
                counts["batch_full"] = 1
            pending = {}
            if jobs and name == lifetag.FN:
                lifetag.refresh(db, "live")
            for url, title, stamp, hint, *timing in jobs:
                if name == lifetag.FN and lifetag.matches(db, title, stamp, hint):
                    db.execute("""UPDATE news.publisher_queue SET processed_at=clock_timestamp(),status='no_section_match',
                        error=NULL,next_try=NULL WHERE url=%s""", (url,))
                    counts["no_section_match"] += 1
                    continue
                reason = None
                try:
                    data = site.get(url)
                    section = article_section(name, url, data, hint)
                    if name == "데일리안":
                        stamp, *timing = published_time(data, stamp, *timing)
                    if not section:
                        counts["no_section_match"] += 1
                        db.execute("""UPDATE news.publisher_queue SET processed_at=clock_timestamp(),status='no_section_match',error=NULL,
                            attempts=attempts+1,next_try=NULL WHERE url=%s""", (url,))
                        continue
                    headline, body = read_page(data, name, title)
                    if body:
                        store_article(db, name, url, headline, stamp, body, section, *timing)
                        counts["saved"] += 1
                        continue
                    if (body == "" and browser and name == render.OUTLET
                            and len(pending) < render.MAX_PAGES):
                        pending[url] = (data, title, stamp, hint, *timing)
                        continue
                    status = "unverified"
                except ERRORS as exc:
                    reason = failures.code(exc)
                    status = "blocked" if site.stopped or isinstance(exc, PermissionError) else "request_error"
                record_failure(db, url, status, counts, reason)
                if site.stopped:
                    break
            if pending:
                retry_empty(db, site, pending, counts)
            if not drain and not site.stopped and (live_site is None or live_site.refresh):
                recovered = recover_categories(db, site, name)
                if recovered:
                    counts["categories_recovered"] = recovered
            if jobs or (not found and live_site is None) or counts:
                print(name, "eligible", found, dict(counts), flush=True)
            return counts
    except ERRORS as exc:
        print(name, "publisher error", repr(exc)[:100], flush=True)
    finally:
        if live_site is None:
            site.session.close()


def collect_direct(db, connect, *, drain=False, browser=True):
    names = list(FEEDS)
    if drain:
        names = [row[0] for row in db.execute("""SELECT DISTINCT publisher
            FROM news.publisher_queue WHERE article_id IS NULL AND next_try<=now()""")
                 if row[0] in FEEDS]
    with ThreadPoolExecutor(max_workers=16) as pool:
        tasks = [pool.submit(process_outlet, connect, name, drain=drain, browser=browser)
                 for name in names]
        for task in tasks:
            task.result()
    print("publisher queue", db.execute("""SELECT status,count(*) FROM news.publisher_queue
          GROUP BY status""").fetchall(), flush=True)
