"""Finite, restartable history import. The realtime queue is never consumed here."""
import argparse
from news import telemetry, failures, lifetag
import gzip
import html
import json
import re
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urljoin

from lxml import etree
from lxml.html import fromstring
from psycopg.types.json import Jsonb

from news.sources.archive import SECTIONS
from news.bodies import FEEDS, KST, RETIRED_PUBLISHERS, Publisher, feed_entries, matches_listing
from news.classification.categories import LEGACY_GROUP, category_for
from news.database import database
from news.publication import listing, precision
from news.sources.dated import DATED, rows
from news.sources.edaily import SECTIONS as EDAILY_SECTIONS
from news.direct import ERRORS, read_page, section_rows
from news.classification.sections import EXTRA_FEEDS, EXTRA_LISTS, article_section, listing_label, published_time

MONTHLY = {
    "이투데이": "/rss/web_sitemap?q=%Y%m",
    "강원일보": "/rss/data/sitemap/monthly/%Y/monthlyArticleList_%Y%m.xml",
    "국민일보": "/rss/data/sitemap/monthly/%Y/monthlyArticleList_%Y%m.xml",
}
DAILY = {
    "문화일보": "/sitemap/articles/%Y/%Y%m%d",
    "한국일보": "/sitemap/daily-articles/%Y%m%d",
    "머니투데이": "/sitemap/news/%Y/%m/%d_1.xml",
    "KBS": "/sitemap/dailyNewsList/%Y%m%d.xml",
    "중앙일보": "/sitemap/articles/%Y/%Y%m%d/",
    "한국경제": "/sitemap/daily-article/%Y%m%d.xml",
    "매일경제": "/sitemap/daily-articles/%Y%m%d",
    "이데일리": "/sitemap/news/%Y%m%d.xml",
    "시대신문": "/sitemap/www/article/%Y/%m/%d_1.xml.gz",
    "뉴시스": "/sitemap/images/%Y/%Y%m%d.xml",
}
PRESS = set("에너지신문 연합인포맥스 디지털투데이 디일렉 뉴스웍스 글로벌경제신문 이코노믹리뷰 핀포인트뉴스 파이낸셜포스트 뉴스퀘스트 강원도민일보 시사저널 더스쿠프 여성신문".split())


DESKS = {"24":"정치","25":"경제","26":"사회","27":"문화","64":"IT","186":"국제"}
ARCHIVES = {
    "마이데일리": ["/latest?page={}"],
    "매일신문": ["/latest_article?page={}"],
    "지디넷코리아": ["/news/?lstcode=0000&page={}"],
    "오마이뉴스": ["/NWS_Web/Articlepage/Total_Article.aspx?PAGE_CD=N0001&pageno={}"],
    "경기일보": [f"/list/{code}?page={{}}" for code in DESKS],
}
LINKS = {
    "마이데일리": '//ul[@class="wcms_outline"]/li/p[@class="title"]/a',
    "매일신문": '//ul[@class="wcms_latest_news"]/li/p[@class="title"]/a',
    "지디넷코리아": '//div[@class="newsPost"]/div[@class="assetText"]/a[contains(@href,"view/?no=")]',
    "오마이뉴스": '//div[@class="news_list"]/div[@class="cont"]/dl/dt/a[contains(@href,"at_pg.aspx")]',
    "경기일보": '//div[@class="news_tit media-body"]//a[contains(@href,"/article/")]',
    "SBS": '//a[@class="news"][contains(@href,"endPage.do")]',
}


def archive_rows(data, origin, name, day, *, times=None):
    doc = fromstring(data.decode("utf8","replace"))
    seen = set()
    for link in doc.xpath(LINKS[name]):
        url = urljoin(origin, link.get("href"))
        if url in seen:
            continue
        seen.add(url)
        title = link.get("title")
        if name == "지디넷코리아":
            # IDs indicate creation time only. Verify publication on the article.
            yield None, None, url
            continue
        if name == "오마이뉴스":
            raw = link.xpath('string(ancestor::div[@class="cont"][1]/p[@class="source"])')
        elif name == "경기일보":
            raw = link.xpath('string(ancestor::div[@class="news_tit media-body"][1]//span[@class="byline"]/span[last()])')
        elif name == "SBS":
            raw = link.xpath('string(.//span[@class="date"])')
        else:
            raw = link.getparent().getparent().text_content()
            title = link.text_content().strip()
        matches = re.findall(r'(?<!\d)(?:20)?(\d\d)[.-](\d\d)[.-](\d\d)\s+(\d\d):(\d\d)(?::(\d\d))?',raw)
        if matches:
            stamp = datetime(2000+int(matches[-1][0]),*(int(v or 0) for v in matches[-1][1:]),tzinfo=KST)
            if name != "SBS" or stamp.date() == day:
                resolution = 'SECOND' if matches[-1][-1] else 'MINUTE'
                yield listing(title, stamp, url, times, 'LISTING', resolution)


def plans(start, end):
    days = [end.date()-timedelta(days=i) for i in range((end.date()-start.date()).days+1)]
    # Start with a complete early day, then check both ends and work backwards.
    if len(days)>1:
        days.insert(1,days.pop())
        if len(days)>2:
            days.insert(0, days.pop())
    for name, (_, *paths) in FEEDS.items():
        for pattern in ARCHIVES.get(name, ()):
            yield name, "archive", pattern, end.date()
        if name == "SBS":
            for day in days:
                yield name, "date", "/news/newsflash.do?pageIdx={page}&pageDate={day:%Y%m%d}", day
        if name in MONTHLY:
            for month in dict.fromkeys(d.replace(day=1) for d in days):
                yield name,"xml",month.strftime(MONTHLY[name]),month
        if name == "조선비즈":
            for offset in range(0,1900,100):
                yield name,"xml","/arc/outboundfeeds/sitemap/?outputType=xml"+(f"&from={offset}" if offset else ""),end.date()
        if name == "조선일보":
            for section in ("economy","politics","national","international","culture-life","entertainments"):
                yield name,"feed",f"/arc/outboundfeeds/news-sitemap/category/{section}/?outputType=xml",end.date()
        if name == "세계일보":
            for i in range(8):
                yield name,"xml",f"/sitemap_day{i}.xml",end.date()
        if name == "이데일리":
            for day in days:
                for code in EDAILY_SECTIONS:
                    yield name, "date", (f"/article/MoreList?categoryCode={code}"
                        "&page={page}&pagesize=100&date={day:%Y%m%d}"), day
        if name in DAILY:
            for day in days:
                yield name, "xml", day.strftime(DAILY[name]), day
        if name in DATED:
            for day in days:
                for pattern in DATED[name]:
                    yield name, "date", pattern, day
        else:
            for pattern in dict.fromkeys([*SECTIONS.get(name,()), *EXTRA_LISTS.get(name,{})]):
                yield name, "list", pattern, end.date()
        if name in PRESS:
            yield name, "press", "/news/articleList.html?page={}&view_type=sm", end.date()
        if name == "파이낸셜뉴스":
            for month in dict.fromkeys(d.strftime("%Y%m") for d in days):
                yield name, "index", "/resource/view_xml/sitemap_index/news-sitemap-index-"+month[:4]+".xml", datetime.strptime(month,"%Y%m").date()
        if name not in DAILY:
            for path in dict.fromkeys([*paths,*EXTRA_FEEDS.get(name,{})]):
                yield name, "feed", path, end.date()


def initialize(db):
    with db.transaction(), db.cursor() as cur:
        cur.execute((Path(__file__).resolve().parents[1] / "history.sql").read_text())
        cur.execute("SELECT id,starts_at,ends_at FROM news.history_runs WHERE finished_at IS NULL")
        active = cur.fetchone()
        if active:
            run,start,end = active
        else:
            cur.execute("""INSERT INTO news.history_runs(starts_at,ends_at)
            VALUES (now()-interval '3 months',now()) RETURNING id,starts_at,ends_at""")
            run, start, end = cur.fetchone()
        cur.executemany("""INSERT INTO news.crawl_progress(run_id,publisher,kind,pattern,day)
            VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""", [(run,*r) for r in plans(start,end)])
        return run


def xml_links(data):
    if data.startswith(b'\x1f\x8b'):
        data = gzip.decompress(data)
    root=etree.fromstring(data,etree.XMLParser(resolve_entities=False,no_network=True,recover=True))
    if root is None or etree.QName(root).localname not in ('urlset','sitemapindex'):
        raise ValueError('not a sitemap')
    return [t.strip() for t in root.xpath('./*/*[local-name()="loc"]/text()')]


def press_rows(data, origin, end, *, times=None):
    doc=fromstring(data.decode('utf8','replace'))
    seen=set()
    for a in doc.xpath('//*[@id="section-list"]//a[contains(@href,"articleView")]'):
        url=urljoin(origin,a.get("href"))
        if url in seen:
            continue
        seen.add(url)
        item=a.xpath("ancestor::li[1]")
        text=item[0].text_content() if item else ""
        m=re.search(r'(?:(20\d\d)[.-])?(\d\d)[.-](\d\d)\s+(\d\d):(\d\d)(?::(\d\d))?',text)
        if m:
            year=int(m[1] or end.year)
            if not m[1] and int(m[2])>end.month and end.month<=3:
                year-=1
            stamp=datetime(year,*(int(v or 0) for v in m.groups()[1:]),tzinfo=KST)
            source = 'LISTING' if m[1] else 'LISTING_INFERRED_YEAR'
            yield listing(None, stamp, url, times, source, 'SECOND' if m[6] else 'MINUTE')
        else:
            yield None, None, url


def page_rows(site, name, kind, pattern, day, page, end, *, times=None):
    offset=1+(page-1)*20 if name=="동아일보" else page
    path=pattern.format(offset,day=day,page=page,offset=(page-1)*20)
    data=site.get(site.origin+path)
    hint=listing_label(name,pattern) or listing_label(name,path)
    if name=="이데일리" and kind=="date":
        items = []
        for record in json.loads(data):
            stamp = datetime.strptime(record["ConfirmDateFormat02"], "%y.%m.%d %H:%M").replace(tzinfo=KST)
            if stamp.date() != day:
                continue
            url = (f"{site.origin}/News/Read?newsId={record['NEWS_ID']}"
                   f"&mediaCodeNo={record['MediaCodeNo']}")
            title = html.unescape(record.get("HEADLINE_HTML_DEL") or record["headline"])
            items.append(listing(title, stamp, url, times, 'LISTING', 'MINUTE'))
            hint = record.get("Category1CodeName")
        return items, hint if category_for(hint or "") else None
    if kind=="archive" or (kind=="date" and name=="SBS"):
        if name=="경기일보":
            hint=DESKS[path.split("?")[0].split("/")[-1]]
        return list(archive_rows(data,site.origin,name,day,times=times)),hint
    if kind=="date":
        result=[r for r in rows(name,site.origin,data,times=times) if r[1].date()==day]
        if name=="더팩트":
            result=[r for r in result if '/read/' in r[2]]
        return result,hint
    if kind=="list":
        if name=="동아일보":
            from news.sources.archive import headlines
            return [(t.text_content().strip(),None,urljoin(site.origin,a.get('href')))
                    for a,t,_ in headlines(name,data)],"경제"
        return list(section_rows(site,name,data,end,times=times)),hint
    if kind=="press":
        return list(press_rows(data,site.origin,end,times=times)),None
    if kind=="feed":
        return list(feed_entries(data,times=times)),hint
    if name in ("머니투데이","KBS","중앙일보"):
        return list(feed_entries(data,times=times)),None
    return [(None,None,url) for url in xml_links(data)
            if not (name=="조선비즈" and re.match(r"https://biz[.]chosun[.]com/(en|jp|cn)/",url))],None


def retry(db, table, where, params, error, stopped, *, fn_url=None):
    reason = failures.code(error)
    missing = fn_url and reason == "HTTP 404"
    retries = 2
    if missing:
        retries = 1
        match = re.fullmatch(r"https://www[.]fnnews[.]com/news/([0-9]{8})[0-9]{10}", fn_url)
        if match:
            try:
                published = datetime.strptime(match[1], "%Y%m%d").date()
            except ValueError:
                pass
            else:
                if published < datetime.now(KST).date() - timedelta(days=1):
                    retries = 0
    delay = 7200 if missing else (1800 if stopped else 300)
    if table == "history_queue":
        where += " AND status='pending'"
    measured = "processed_at=clock_timestamp()," if table == "history_queue" else ""
    db.execute(f"""UPDATE news.{table} SET {measured} attempts=attempts+1,
        status=CASE WHEN attempts>=%s THEN 'failed' ELSE 'pending' END,
        error=%s,next_try=now()+make_interval(secs=>%s) WHERE {where}""",
        (retries,reason,delay,*params))


def scan(db,site,name,run,start,end,task):
    key,kind,pattern,day,page,last=task
    try:
        times = {}
        items,hint=page_rows(site,name,kind,pattern,day,page,end,times=times)
        items=[(t,s,u) for t,s,u in items if u.startswith(site.origin+'/')]
        status="pending"
        stamps=[s for _,s,_ in items if s]
        if not items:
            status="empty" if page==1 else "limited"
        elif kind in ("xml","index"):
            status="scanned"
        elif kind=="feed" or (kind=="list" and "{}" not in pattern):
            status="limited"
        elif items[-1][2]==last:
            status="repeat"
        elif kind!="date" and stamps and max(stamps)<start:
            status="boundary"
        elif page>=10000:
            status="limited"
        if kind=="date" and status in ("limited","empty","repeat") and page>1:
            status="scanned"
        with db.transaction(),db.cursor() as cur:
            if kind=="index":
                cur.executemany("""INSERT INTO news.crawl_progress(run_id,publisher,kind,pattern,day)
                    VALUES(%s,%s,'xml',%s,%s) ON CONFLICT DO NOTHING""",
                    [(run,name,u[len(site.origin):],day) for _,_,u in items
                     if f"sitemap-{day:%Y%m}-" in u])
            else:
                cur.executemany("""INSERT INTO news.history_queue
                    (run_id,publisher,url,title,stamp,hint,published_at_source,published_at_precision)
                    VALUES(%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                    [(run,name,u,t,s,hint,*times.get((u,s),(None,None))) for t,s,u in items
                     if s is None or start<=s<=end])
            cur.execute("""UPDATE news.crawl_progress SET page=page+1,last_url=%s,
                oldest=least(oldest,%s),status=%s,error=NULL,attempts=0,next_try=now()
                WHERE id=%s""",(items[-1][2] if items else None,min(stamps,default=None),status,key))
    except (*ERRORS, OSError, TypeError, IndexError, AttributeError, KeyError) as exc:
        retry(db,"crawl_progress","id=%s",(key,),exc,site.stopped)


def metadata(data, title, stamp, source=None, resolution=None):
    doc=fromstring(data.decode("utf8","replace"))
    if not title:
        title=doc.xpath('string(//meta[@property="og:title"]/@content)').strip()
        if not title:
            title=doc.xpath('string(//h1)').strip()
    stamp,source,resolution=published_time(data,stamp,source,resolution)
    if stamp is None:
        for raw in doc.xpath('//meta[@property="article:published_time" or @property="dd:published_time" or @property="og:pubdate" or @name="DC.date.issued"]/@content'):
            try:
                dt=datetime.fromisoformat(raw)
                stamp=dt if dt.tzinfo else dt.replace(tzinfo=KST)
                source, resolution = 'ARTICLE_META', precision(raw)
                break
            except ValueError:
                continue
    if stamp is None:
        for script in doc.xpath('//script[@type="application/ld+json"]/text()'):
            try:
                data_obj=json.loads(script)
                for item in data_obj if isinstance(data_obj,list) else [data_obj]:
                    if isinstance(item,dict) and item.get("datePublished"):
                        date=datetime.fromisoformat(item["datePublished"])
                        stamp=date.astimezone(KST) if date.tzinfo else date.replace(tzinfo=KST)
                        return title, stamp, 'JSON_LD', precision(item['datePublished'])
            except (ValueError,TypeError):
                continue
    return title, stamp, source, resolution


def _store_article(db, name, url, title, stamp, body, section, run, collected_at, source, resolution):
    # Recheck after the fetch, under the queue transaction's row locks.
    prior = db.execute("""SELECT id,title,summary,content IS NOT NULL FROM news.news_articles
        WHERE content_url=%s OR (source='PUBLISHER' AND external_id=%s)
        ORDER BY id FOR UPDATE""", (url, url)).fetchall()
    if prior:
        if any(saved for _, _, _, saved in prior):
            return "existing"
        matches = [i for i, old, summary, _ in prior if matches_listing(old, summary, title, body)]
        if len(matches) != 1:
            return "unverified"
        db.execute("""UPDATE news.news_articles SET content=%s,content_url=%s,
            content_status='saved',content_checked_at=now(),content_fetched_at=%s
            WHERE id=%s AND content IS NULL""", (body, url, collected_at, matches[0]))
        return "saved"

    raw = dict(title=title, url=url, section=section, published_at=stamp.isoformat(), history_run=run)
    result = db.execute("""INSERT INTO news.news_articles
        (source,external_id,publisher,title,url,published_at,raw_data,content,
         content_url,content_status,content_checked_at,content_fetched_at,
         original_category,category,collection_mode,published_at_source,published_at_precision)
        SELECT 'PUBLISHER',%s,%s,%s,%s,%s,%s,%s,%s,'saved',now(),%s,%s,%s,'BACKFILL',%s,%s
        WHERE NOT EXISTS(SELECT FROM news.news_articles WHERE content_url=%s)
        ON CONFLICT (source,external_id) DO NOTHING""",
        (url, name, title, url, stamp, Jsonb(raw), body, url, collected_at,
         None if section == LEGACY_GROUP else section, category_for(section), source, resolution, url))
    return "saved" if result.rowcount else "existing"


def article(db,site,name,run,start,end,row):
    url,title,stamp,hint,*timing=row
    exists=db.execute("SELECT 1 FROM news.news_articles WHERE content_url=%s AND content IS NOT NULL LIMIT 1",(url,)).fetchone()
    status="existing"
    if not timing:
        timing=[None,None]
    try:
        if not exists and name == lifetag.FN and lifetag.matches(db, title, stamp, hint):
            db.execute("""UPDATE news.history_queue SET processed_at=clock_timestamp(),status='excluded',error=NULL
                WHERE run_id=%s AND url=%s AND status='pending'""", (run,url))
            return
        if not exists:
            data=site.get(url)
            if name == "데일리안" and stamp == end and timing[0] in (None, 'RELATIVE'):
                stamp = None
                timing = [None, None]
            title, stamp, *timing = metadata(data, title, stamp, *timing)
            section=article_section(name,url,data,hint)
            if not stamp or not title:
                status="unverified"
            elif not start<=stamp<=end:
                status="outside"
            elif not section or (name=="더팩트" and not category_for(section)):
                status="excluded"
            else:
                title, body = read_page(data, name, title)
                status="saved" if body else "unverified"
                collected_at = datetime.now(KST) if body else None
        with db.transaction():
            if status=="saved":
                db.execute("SET LOCAL pipeline.processing_mode='BACKFILL'")
                status = _store_article(db, name, url, title, stamp, body, section, run, collected_at, *timing)
            db.execute("""UPDATE news.history_queue SET processed_at=clock_timestamp(),status=%s,stamp=%s,error=NULL,
                published_at_source=%s,published_at_precision=%s
                WHERE run_id=%s AND url=%s AND status='pending'""",(status,stamp,*timing,run,url))
    except PermissionError as exc:
        db.execute("UPDATE news.history_queue SET processed_at=clock_timestamp(),status='blocked',error=%s WHERE run_id=%s AND url=%s AND status='pending'",
                   (failures.code(exc),run,url))
    except (*ERRORS, TypeError, AttributeError, IndexError) as exc:
        retry(db,"history_queue","run_id=%s AND url=%s",(run,url),exc,site.stopped,fn_url=url if name==lifetag.FN else None)


# Realtime holds its own pre-existing session lock. Observe it without taking it.
def live(db):
    return db.execute("""SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory'
        AND classid=34278 AND objid=2 AND objsubid=2 AND granted
        AND database=(SELECT oid FROM pg_database WHERE datname=current_database()))""").fetchone()[0]


# work() submits at most one worker per publisher in each batch.
_RULES = {}
_RULE_FAILURES = {}


def history_rules(db, site, name, run):
    cached = _RULES.get(site.origin)
    if cached and time.monotonic() < cached[0]:
        site.rules = cached[1]
        return True
    try:
        site.load_rules()
    except ERRORS as exc:
        failures_so_far = min(_RULE_FAILURES.get(name, 0) + 1, 5)
        _RULE_FAILURES[name] = failures_so_far
        transient = failures.code(exc) in ("timeout", "network")
        delay = max(60 * 2 ** (failures_so_far - 1) if transient else 1800,
                    int(site.retry_after) + 1)
        # Persist the cooldown across restarts. No URL or list was attempted.
        with db.transaction():
            for table in ("crawl_progress", "history_queue"):
                db.execute(f"""UPDATE news.{table} SET next_try=now()+make_interval(secs=>%s)
                    WHERE run_id=%s AND publisher=%s AND status='pending'
                    AND next_try < now()+make_interval(secs=>%s)""", (delay, run, name, delay))
        print(datetime.now(KST).isoformat(), name, "rules", type(exc).__name__,
              failures.code(exc), "retry in", delay, flush=True)
        return False
    _RULE_FAILURES.pop(name, None)
    _RULES[site.origin] = (time.monotonic() + 600, site.rules)
    return True


def worker(name, run, start, end):
    site=Publisher(FEEDS[name][0])
    site.monitor_source = (name, "history")
    try:
        with database() as db:
            if live(db):
                return
            if not history_rules(db, site, name, run):
                return
            # Bound the discovery lead for large monthly or daily sitemaps.
            full=db.execute("""SELECT EXISTS(SELECT 1 FROM news.history_queue
                WHERE run_id=%s AND publisher=%s AND status='pending' OFFSET 5000)""",(run,name)).fetchone()[0]
            tasks=[] if full else db.execute("""SELECT id,kind,pattern,day,page,last_url FROM news.crawl_progress
                WHERE run_id=%s AND publisher=%s AND status='pending' AND next_try<=now()
                ORDER BY next_try,id LIMIT 6""",(run,name)).fetchall()
            for task in tasks:
                if site.stopped or live(db):
                    break
                scan(db,site,name,run,start,end,task)
            jobs=db.execute("""SELECT url,title,stamp,hint,published_at_source,published_at_precision FROM news.history_queue
                WHERE run_id=%s AND publisher=%s AND status='pending' AND next_try<=now()
                ORDER BY stamp ASC NULLS LAST,next_try,url LIMIT 32""",(run,name)).fetchall()
            if name == lifetag.FN and not site.stopped and any(t and s for _,t,s,*_ in jobs):
                lifetag.refresh(db, "history")
            for row in jobs:
                if site.stopped or live(db):
                    break
                article(db,site,name,run,start,end,row)
            if site.stopped:
                for table in ("crawl_progress","history_queue"):
                    db.execute(f"""UPDATE news.{table} SET next_try=now()+interval '30 minutes'
                        WHERE run_id=%s AND publisher=%s AND status='pending' AND next_try<=now()""",(run,name))
    finally:
        site.session.close()


def work(db,run):
    start,end=db.execute("SELECT starts_at,ends_at FROM news.history_runs WHERE id=%s",(run,)).fetchone()
    print("History",run,start,end,flush=True)
    # Retire old jobs before counting or scheduling, including delayed retries.
    with db.transaction():
        for table in ("crawl_progress", "history_queue"):
            db.execute(f"""UPDATE news.{table} SET status='unsupported',next_try=NULL
                WHERE run_id=%s AND publisher=ANY(%s) AND status='pending'""",
                       (run, RETIRED_PUBLISHERS))
    saved, waiting, lists = db.execute("""
        SELECT count(*) FILTER(WHERE status='saved'),count(*) FILTER(WHERE status='pending'),
        (SELECT count(*) FROM news.crawl_progress WHERE run_id=%s AND status='pending')
        FROM news.history_queue WHERE run_id=%s""", (run, run)).fetchone()
    telemetry.checkpoint(run, saved, waiting, lists)
    turns = {n: 0 for n in FEEDS}
    for (name,) in db.execute("""SELECT DISTINCT publisher FROM news.crawl_progress
            WHERE run_id=%s AND (page>1 OR attempts>0)""",(run,)):
        turns[name]=1
    with ThreadPoolExecutor(12) as pool:
        while True:
            if live(db):
                time.sleep(5)
                continue
            pending=db.execute("""SELECT publisher,min(due) FROM (
                SELECT publisher,min(next_try) due FROM news.crawl_progress
                WHERE run_id=%s AND status='pending' GROUP BY publisher UNION ALL
                SELECT publisher,min(next_try) due FROM news.history_queue
                WHERE run_id=%s AND status='pending' GROUP BY publisher
                ) a GROUP BY publisher ORDER BY min(due),publisher""",(run,run)).fetchall()
            if not pending:
                db.execute("UPDATE news.history_runs SET finished_at=now() WHERE id=%s",(run,))
                print("History queue finished",run,flush=True)
                return
            names=[name for name,due in pending if due<=datetime.now(KST)]
            if not names:
                print(datetime.now(KST).isoformat(), "waiting until", pending[0][1], flush=True)
                time.sleep(30)
                continue
            names.sort(key=lambda n:(turns[n],n not in DAILY))
            batch=names[:12]
            print(datetime.now(KST).isoformat(),batch,flush=True)
            futures=[pool.submit(worker,n,run,start,end) for n in batch]
            for future in futures:
                try:
                    future.result()
                except Exception:
                    traceback.print_exc()
                    time.sleep(10)
            for name in batch:
                turns[name]+=1
            time.sleep(2)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--init",action="store_true")
    args=parser.parse_args()
    with database() as db:
        if args.init:
            print("Run",initialize(db))
            return
        if not db.execute("SELECT pg_try_advisory_lock(34278,3)").fetchone()[0]:
            return
        row=db.execute("SELECT id FROM news.history_runs WHERE finished_at IS NULL ORDER BY id LIMIT 1").fetchone()
        if row:
            work(db,row[0])
