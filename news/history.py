"""Finite, restartable history import. The realtime queue is never consumed here."""
import argparse
from news import telemetry, failures, lifetag
import gzip
import html
import json
import math
from dataclasses import dataclass
import re
import time
import traceback
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urljoin

from lxml import etree
from lxml.html import fromstring
from psycopg.types.json import Jsonb

from news.sources.archive import SECTIONS
from news.bodies import FEEDS, KST, Publisher, feed_entries
from news.classification.categories import LEGACY_GROUP, category_for
from news.database import database
from news.sources.dated import DATED, rows
from news.sources.edaily import SECTIONS as EDAILY_SECTIONS
from news.direct import ERRORS, read_article, section_rows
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


def archive_rows(data, origin, name, day):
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
                yield title, stamp, url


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


def sitemap_rows(data, *, include_title=False):
    if data.startswith(b'\x1f\x8b'):
        data = gzip.decompress(data)
    root=etree.fromstring(data,etree.XMLParser(resolve_entities=False,no_network=True,recover=True))
    if root is None or etree.QName(root).localname not in ('urlset','sitemapindex'):
        raise ValueError('not a sitemap')
    news = "{http://www.google.com/schemas/sitemap-news/0.9}"
    for entry in root:
        url = entry.findtext("{*}loc", "").strip()
        if not url:
            continue
        # lastmod and calendar-only dates cannot establish the publication instant.
        dates = entry.findall(f"{news}news/{news}publication_date")
        stamp = None
        if len(dates) == 1 and dates[0].text:
            raw = dates[0].text.strip()
            if not raw.endswith("-00:00") and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)", raw):
                try:
                    stamp = datetime.fromisoformat(raw).astimezone(KST)
                except (ValueError, OverflowError):
                    pass
        title = entry.findtext(".//{*}title", "").strip() if include_title else None
        yield html.unescape(title) if title else None, stamp, url


def xml_links(data):
    return [url for _, _, url in sitemap_rows(data)]


def press_rows(data, origin, end):
    doc=fromstring(data.decode('utf8','replace'))
    seen=set()
    for a in doc.xpath('//*[@id="section-list"]//a[contains(@href,"articleView")]'):
        url=urljoin(origin,a.get("href"))
        if url in seen:
            continue
        seen.add(url)
        item=a.xpath("ancestor::li[1]")
        text=item[0].text_content() if item else ""
        m=re.search(r'(?:(20\d\d)[.-])?(\d\d)[.-](\d\d)\s+(\d\d):(\d\d)',text)
        stamp=None
        if m:
            year=int(m[1] or end.year)
            if not m[1] and int(m[2])>end.month and end.month<=3:
                year-=1
            stamp=datetime(year,*map(int,m.groups()[1:]),tzinfo=KST)
        yield None,stamp,url


def page_rows(site, name, kind, pattern, day, page, end):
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
            items.append((title, stamp, url))
            hint = record.get("Category1CodeName")
        return items, hint if category_for(hint or "") else None
    if kind=="archive" or (kind=="date" and name=="SBS"):
        if name=="경기일보":
            hint=DESKS[path.split("?")[0].split("/")[-1]]
        return list(archive_rows(data,site.origin,name,day)),hint
    if kind=="date":
        result=[r for r in rows(name,site.origin,data) if r[1].date()==day]
        if name=="더팩트":
            result=[r for r in result if '/read/' in r[2]]
        return result,hint
    if kind=="list":
        if name=="동아일보":
            from news.sources.archive import headlines
            return [(t.text_content().strip(),None,urljoin(site.origin,a.get('href')))
                    for a,t,_ in headlines(name,data)],"경제"
        return list(section_rows(site,name,data,end)),hint
    if kind=="press":
        return list(press_rows(data,site.origin,end)),None
    if kind=="feed":
        return list(feed_entries(data)),hint
    titles = name in ("머니투데이","KBS","중앙일보")
    return [(title,stamp,url) for title,stamp,url in sitemap_rows(data, include_title=titles)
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
        items,hint=page_rows(site,name,kind,pattern,day,page,end)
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
                cur.executemany("""INSERT INTO news.history_queue(run_id,publisher,url,title,stamp,hint)
                    VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                    [(run,name,u,t,s,hint) for t,s,u in items
                     if s is None or start<=s<=end])
            cur.execute("""UPDATE news.crawl_progress SET page=page+1,last_url=%s,
                oldest=least(oldest,%s),status=%s,error=NULL,attempts=0,next_try=now()
                WHERE id=%s""",(items[-1][2] if items else None,min(stamps,default=None),status,key))
    except (*ERRORS, OSError, TypeError, IndexError, AttributeError, KeyError) as exc:
        retry(db,"crawl_progress","id=%s",(key,),exc,site.stopped)


def metadata(data, title, stamp):
    doc=fromstring(data.decode("utf8","replace"))
    if not title:
        title=doc.xpath('string(//meta[@property="og:title"]/@content)').strip()
        if not title:
            title=doc.xpath('string(//h1)').strip()
    stamp=published_time(data,stamp)
    if stamp is None:
        for raw in doc.xpath('//meta[@property="article:published_time" or @property="dd:published_time" or @property="og:pubdate" or @name="DC.date.issued"]/@content'):
            try:
                dt=datetime.fromisoformat(raw)
                stamp=dt if dt.tzinfo else dt.replace(tzinfo=KST)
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
                        return title,date.astimezone(KST) if date.tzinfo else date.replace(tzinfo=KST)
            except (ValueError,TypeError):
                continue
    return title,stamp


def article(db,site,name,run,start,end,row):
    url,title,stamp,hint=row
    exists=db.execute("SELECT 1 FROM news.news_articles WHERE content_url=%s LIMIT 1",(url,)).fetchone()
    status="existing"
    try:
        if not exists and name == lifetag.FN and lifetag.matches(db, title, stamp, hint):
            db.execute("""UPDATE news.history_queue SET processed_at=clock_timestamp(),status='excluded',error=NULL
                WHERE run_id=%s AND url=%s AND status='pending'""", (run,url))
            return
        if not exists:
            data=site.get(url)
            if name=="데일리안" and stamp==end:
                stamp=None
            title,stamp=metadata(data,title,stamp)
            section=article_section(name,url,data,hint)
            if not stamp or not title:
                status="unverified"
            elif not start<=stamp<=end:
                status="outside"
            elif not section or (name=="더팩트" and not category_for(section)):
                status="excluded"
            else:
                body=read_article(data,name,title)
                status="saved" if body else "unverified"
        with db.transaction():
            if status=="saved":
                result=db.execute("""INSERT INTO news.news_articles
                    (source,external_id,publisher,title,url,published_at,raw_data,content,
                     content_url,content_status,content_checked_at,content_fetched_at,
                     original_category,category,collection_mode)
                    SELECT 'PUBLISHER',%s,%s,%s,%s,%s,%s,%s,%s,'saved',now(),now(),%s,%s,'BACKFILL'
                    WHERE NOT EXISTS(SELECT FROM news.news_articles WHERE content_url=%s)
                    ON CONFLICT (source,external_id) DO NOTHING""",
                    (url,name,title,url,stamp,Jsonb(dict(title=title,url=url,section=section,
                     published_at=stamp.isoformat(),history_run=run)),body,url,
                     None if section==LEGACY_GROUP else section,category_for(section),url))
                if not result.rowcount:
                    status="existing"
            db.execute("""UPDATE news.history_queue SET processed_at=clock_timestamp(),status=%s,stamp=%s,error=NULL
                WHERE run_id=%s AND url=%s AND status='pending'""",(status,stamp,run,url))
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


# dispatch() keeps a single active worker per origin.
_NEXT_REQUEST = {}
_RULES = {}
_RULE_FAILURES = {}


def defer_publisher(db, run, name, delay):
    # Persist the cooldown across restarts. Never shorten an existing deadline.
    with db.transaction():
        for table in ("crawl_progress", "history_queue"):
            db.execute(f"""UPDATE news.{table} SET next_try=now()+make_interval(secs=>%s)
                WHERE run_id=%s AND publisher=%s AND status='pending'
                AND next_try < now()+make_interval(secs=>%s)""", (delay, run, name, delay))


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
        defer_publisher(db, run, name, delay)
        print(datetime.now(KST).isoformat(), name, "rules", type(exc).__name__,
              failures.code(exc), "retry in", delay, flush=True)
        return False
    _RULE_FAILURES.pop(name, None)
    _RULES[site.origin] = (time.monotonic() + 600, site.rules)
    return True


def worker(name, run, start, end):
    site=Publisher(FEEDS[name][0])
    site.monitor_source = (name, "history")
    site.next_request = _NEXT_REQUEST.get(site.origin, 0)
    units = 0
    try:
        with database() as db:
            if live(db):
                return
            if not history_rules(db, site, name, run):
                return
            # Bound the discovery lead for large monthly or daily sitemaps.
            full=db.execute("""SELECT EXISTS(SELECT 1 FROM news.history_queue
                WHERE run_id=%s AND publisher=%s AND status='pending' AND next_try<=now() OFFSET 5000)""",(run,name)).fetchone()[0]
            tasks=[] if full else db.execute("""SELECT id,kind,pattern,day,page,last_url FROM news.crawl_progress
                WHERE run_id=%s AND publisher=%s AND status='pending' AND next_try<=now()
                ORDER BY next_try,id LIMIT 6""",(run,name)).fetchall()
            for task in tasks:
                if site.stopped or live(db):
                    break
                scan(db,site,name,run,start,end,task)
                units += 1
            jobs=db.execute("""SELECT url,title,stamp,hint FROM news.history_queue
                WHERE run_id=%s AND publisher=%s AND status='pending' AND next_try<=now()
                ORDER BY stamp ASC NULLS LAST,next_try,url LIMIT 32""",(run,name)).fetchall()
            if name == lifetag.FN and not site.stopped and any(t and s for _,t,s,_ in jobs) and not live(db):
                lifetag.refresh(db, "history")
            for row in jobs:
                if site.stopped or live(db):
                    break
                article(db,site,name,run,start,end,row)
                units += 1
            if site.stopped:
                defer_publisher(db, run, name, max(1800, int(site.retry_after)+1))
            return units
    finally:
        _NEXT_REQUEST[site.origin] = site.next_request
        site.session.close()


SLOTS = 12


@dataclass
class Backlog:
    due: datetime
    depth: int
    oldest: datetime
    skipped: int = 0
    seconds_per_job: float = 1.0

    def priority(self, now):
        # Both boosts are bounded. Skipped turns eventually beat any backlog.
        age = max(0, (now-self.oldest).total_seconds())
        return self.skipped + min(12, math.log2(1+self.depth*self.seconds_per_job/32)) + min(2, age/3600)


def backlogs(db, run, names=None):
    # Refresh only the publishers whose worker returned. The session lock
    # makes work() the only producer of new tasks for this run.
    restrict = "" if names is None else " AND publisher=ANY(%s)"
    args = (run,) if names is None else (run, names)
    rows = db.execute(f"""
        SELECT publisher,min(due),sum(depth)::bigint,min(oldest) FROM (
          SELECT publisher,min(next_try) due,count(*) depth,min(next_try) oldest
          FROM news.crawl_progress WHERE run_id=%s AND status='pending'{restrict}
          GROUP BY publisher UNION ALL
          SELECT publisher,min(next_try),count(*),min(coalesce(first_seen_at,next_try))
          FROM news.history_queue WHERE run_id=%s AND status='pending'{restrict}
          GROUP BY publisher
        ) q GROUP BY publisher""", args+args).fetchall()
    return {name: Backlog(due, depth, oldest) for name,due,depth,oldest in rows}


def choose(pending, active, now):
    if len(active) >= SLOTS:
        return []
    busy = {FEEDS[name][0] for name in active}
    ready = [n for n,b in pending.items() if b.due <= now and n not in active]
    ready.sort(key=lambda n: (-pending[n].priority(now), pending[n].due, n))
    chosen = []
    for name in ready:
        host = FEEDS[name][0]
        if host not in busy and len(chosen)+len(active) < SLOTS:
            chosen.append(name)
            busy.add(host)
            pending[name].skipped = 0
        else:
            pending[name].skipped += 1
    return chosen


def dispatch(db, run, start, end):
    while live(db):
        time.sleep(5)
    pending = backlogs(db, run)
    running = {}
    with ThreadPoolExecutor(SLOTS) as pool:
        while pending or running:
            now = datetime.now(KST)
            paused = live(db)
            if not paused:
                names = choose(pending, {v[0] for v in running.values()}, now)
                if names:
                    print(now.isoformat(), names, flush=True)
                for name in names:
                    future = pool.submit(worker, name, run, start, end)
                    running[future] = (name, time.monotonic())
            if not running:
                if paused:
                    time.sleep(5)
                else:
                    due = min(b.due for b in pending.values())
                    print(now.isoformat(), "waiting until", due, flush=True)
                    time.sleep(min(30, max(.1, (due-now).total_seconds())))
                continue
            finished, _ = wait(running, timeout=1, return_when=FIRST_COMPLETED)
            if not finished:
                continue
            results = {}
            for future in finished:
                name, began = running.pop(future)
                try:
                    units = future.result() or 0
                except Exception:
                    traceback.print_exc()
                    units = -1
                results[name] = (units, time.monotonic()-began)
            # Give the foreground path priority over potentially large queue scans.
            while live(db):
                time.sleep(5)
            refreshed = backlogs(db, run, list(results))
            for name, (units, elapsed) in results.items():
                old = pending.pop(name)
                if name not in refreshed:
                    continue
                item = refreshed[name]
                item.seconds_per_job = old.seconds_per_job
                if units > 0:
                    item.seconds_per_job = .5 * (old.seconds_per_job + elapsed/units)
                elif units < 0:
                    item.due = max(item.due, datetime.now(KST)+timedelta(seconds=10))
                pending[name] = item


def work(db,run):
    start,end=db.execute("SELECT starts_at,ends_at FROM news.history_runs WHERE id=%s",(run,)).fetchone()
    print("History",run,start,end,flush=True)
    saved, waiting, lists = db.execute("""
        SELECT count(*) FILTER(WHERE status='saved'),count(*) FILTER(WHERE status='pending'),
        (SELECT count(*) FROM news.crawl_progress WHERE run_id=%s AND status='pending')
        FROM news.history_queue WHERE run_id=%s""", (run, run)).fetchone()
    telemetry.checkpoint(run, saved, waiting, lists)
    dispatch(db, run, start, end)
    db.execute("UPDATE news.history_runs SET finished_at=now() WHERE id=%s",(run,))
    print("History queue finished",run,flush=True)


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
