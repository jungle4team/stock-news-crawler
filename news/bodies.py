"""Match news listings to the publishers' own news sitemaps and article pages."""
import html
from news import telemetry
from news.article_html import access_restricted, drop_excluded, visible_text
from email.utils import parsedate_to_datetime
from news.sources import edaily
from news.publication import listing, precision
from news.sources.press_search import SEARCH, lookup
from news.sources.dated import DATED, dated_entries
import json
import re
import time
import threading
import unicodedata
from difflib import SequenceMatcher
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from urllib.parse import urljoin, urlsplit

import requests
from lxml import etree
from lxml.html import fromstring
from protego import Protego
from trafilatura import extract

from news.sources.archive import archive_entries

WRITE_LOCK = threading.Lock()
AGENT = "JAY-NewsCollector/1.0"
KST = timezone(timedelta(hours=9))
# Old, unfinished runs can still have queued work for these publishers.
RETIRED_PUBLISHERS = ["부산일보"]
FEEDS = {
    "에너지신문": ("www.energy-news.co.kr", "/sitemap.xml"),
    "연합인포맥스": ("news.einfomax.co.kr", "/sitemap.xml"),
    "한경비즈니스": ("magazine.hankyung.com",),
    "스포츠서울": ("www.sportsseoul.com",),
    "경향신문": ("www.khan.co.kr",),
    "노컷뉴스": ("www.nocutnews.co.kr",),
    "YTN": ("www.ytn.co.kr",),
    "연합뉴스TV": ("www.yonhapnewstv.co.kr",),
    "시대신문": ("www.sidae.com", "/sitemap/www/economy.xml", "/sitemap/www/industry.xml",
                "/sitemap/www/finance.xml"),
    "뉴스웨이": ("www.newsway.co.kr",),
    "매일경제": ("www.mk.co.kr", "/sitemap/latest-articles/"),
    "조선비즈": ("biz.chosun.com", "/arc/outboundfeeds/news-sitemap/?outputType=xml"),
    "조선일보": ("www.chosun.com", "/arc/outboundfeeds/news-sitemap/?outputType=xml"),
    "헤럴드경제": ("biz.heraldcorp.com",),
    "디지털타임스": ("www.dt.co.kr",),
    "데일리안": ("www.dailian.co.kr",),
    "더팩트": ("news.tf.co.kr",),
    "한국경제TV": ("www.wowtv.co.kr",),
    "이투데이": ("www.etoday.co.kr", "/rss/news_sitemap"),
    "디지털투데이": ("www.digitaltoday.co.kr", "/sitemap.xml"),
    "디일렉": ("www.thelec.kr", "/sitemap.xml"),
    "뉴스웍스": ("www.newsworks.co.kr", "/sitemap.xml"),
    "글로벌경제신문": ("www.getnews.co.kr", "/sitemap.xml"),
    "이코노믹리뷰": ("www.econovill.com", "/sitemap.xml"),
    "핀포인트뉴스": ("www.pinpointnews.co.kr", "/sitemap.xml"),
    "파이낸셜포스트": ("www.financialpost.co.kr", "/sitemap.xml"),
    "뉴스퀘스트": ("www.newsquest.co.kr", "/sitemap.xml"),
    "세계일보": ("www.segye.com", "/Articles/RSSList/segye_economy.xml"),
    "블로터": ("www.bloter.net",),
    "아이뉴스24": ("www.inews24.com",),
    "이데일리": ("www.edaily.co.kr", "/sitemap/latest-article.xml"),
    "디지털데일리": ("www.ddaily.co.kr",),
    "전자신문": ("www.etnews.com",),
    "파이낸셜뉴스": ("www.fnnews.com", "/sitemap/news/latest.xml"),
    "연합뉴스": ("www.yna.co.kr", *(f"/news-sitemap{i}.xml" for i in range(3, 7))),
    "뉴스1": ("www.news1.kr", *(f"/api/feeds/news-sitemap/section/{section}"
                             for section in ("latest", "finance", "industry", "economy",
                                             "it-science", "bio", "realestate"))),
    "서울경제": ("www.sedaily.com", "/sitemap/latestnews"),
    "국민일보": ("www.kmib.co.kr", "/rss/data/sitemap/recentArticlelist.xml"),
    "한국일보": ("www.hankookilbo.com", "/sitemap/latest-articles"),
    "KBS": ("news.kbs.co.kr", "/sitemap/recentNewsList.xml"),
    "중앙일보": ("www.joongang.co.kr",),
    "SBS": ("news.sbs.co.kr", "/news/sitemap.do"),
    "오마이뉴스": ("www.ohmynews.com", "/NWS_Web/View/latestnews.aspx"),
    "문화일보": ("www.munhwa.com", "/sitemap/latest-articles"),
    "강원일보": ("www.kwnews.co.kr", "/sitemap.xml"),
    "강원도민일보": ("www.kado.net", "/sitemap.xml"),
    "경기일보": ("www.kyeonggi.com", "/sitemap.xml"),
    "매일신문": ("www.imaeil.com", "/sitemap.xml"),
    "시사저널": ("www.sisajournal.com", "/sitemap.xml"),
    "더스쿠프": ("www.thescoop.co.kr", "/sitemap.xml"),
    "여성신문": ("www.womennews.co.kr", "/sitemap.xml"),
    "마이데일리": ("www.mydaily.co.kr", "/sitemap.xml"),
    "뉴시스": ("www.newsis.com", "/newsis_news_google.xml"),
    "한국경제": ("www.hankyung.com", "/sitemap/latest-article.xml"),
    "머니투데이": ("www.mt.co.kr", "/sitemap/latest.xml"),
    "동아일보": ("www.donga.com", "/sitemap/donga-newsmap.xml"),
    "지디넷코리아": ("zdnet.co.kr", "/feed/article_list2.xml"),
    "서울신문": ("www.seoul.co.kr", "/sitemap/sitemap_latestArticle"),
}


def normalize(text):
    return re.sub(r"[\W_]", "", unicodedata.normalize("NFKC", html.unescape(text))).lower()


def feed_entries(data, *, times=None):
    parser = etree.XMLParser(resolve_entities=False, no_network=True, recover=True)
    root = etree.fromstring(data, parser)
    if root is not None and root.tag == "rss":
        for entry in root.findall("./channel/item"):
            try:
                raw = entry.findtext("pubDate", "")
                stamp = parsedate_to_datetime(raw)
            except (TypeError, ValueError, OverflowError):
                continue
            if stamp.tzinfo and entry.findtext("title") and entry.findtext("link"):
                yield listing(html.unescape(entry.findtext("title")).strip(),
                              stamp.astimezone(KST), entry.findtext("link").strip(),
                              times, 'RSS', precision(raw))
        return
    if root is None or etree.QName(root).localname != 'urlset':
        raise ValueError("Invalid sitemap")
    for entry in root.findall("{*}url"):
        url = entry.findtext("{*}loc", "").strip()
        title = entry.findtext(".//{*}title", "")
        stamp = entry.findtext(".//{*}publication_date", "")
        try:
            date = datetime.fromisoformat(stamp.strip())
        except ValueError:
            continue
        if title and date.tzinfo:
            yield listing(html.unescape(title).strip(), date.astimezone(KST), url,
                          times, 'SITEMAP', precision(stamp))


def read_feed(data):
    # Only matching against legacy listings needs minute precision.
    for title, date, url in feed_entries(data):
        yield normalize(title), date.replace(second=0, microsecond=0), url


def news1_text(data):
    page = fromstring(data.decode("utf-8"))
    scripts = page.xpath('//script[@id="__NEXT_DATA__"]/text()')
    if not scripts:
        return None
    try:
        parts = json.loads(scripts[0])["props"]["pageProps"]["articleView"]["contentArrange"]
    except (TypeError, KeyError, ValueError):
        return None
    if not isinstance(parts, list) or any(not isinstance(part, dict) for part in parts):
        return None
    return "\n".join(fromstring(part["content"]).text_content().strip()
                     for part in parts if part.get("type") == "text"
                     and isinstance(part.get("content"), str) and part["content"].strip())


# A page-wide extractor can select related stories or skip text after photos and ads.
# For these publishers a missing or ambiguous body must fail closed.
SCOPED_BODIES = {
    "국민일보": '//*[@id="articleBody"]',
    "이투데이": '//div[contains(concat(" ",normalize-space(@class)," ")," articleView ")]',
    "매일경제": '//div[contains(concat(" ",normalize-space(@class)," ")," news_cnt_detail_wrap ")]',
    "전자신문": '//*[@id="articleBody"]',
    "조선비즈": '//section[contains(concat(" ",normalize-space(@class)," ")," article-body ")]',
    "KBS": '//*[@id="cont_newstext" and not(ancestor::*[@id="mailHtmlContents"])]',
    "뉴시스": '//div[contains(concat(" ",normalize-space(@class)," ")," viewer ")]//article',
    "오마이뉴스": '//div[contains(concat(" ",normalize-space(@class)," ")," at_contents ")]',
    "이데일리": '//div[contains(concat(" ",normalize-space(@class)," ")," news_body ")]',
    "노컷뉴스": '//*[@id="pnlContent"]',
    "한경비즈니스": '//*[@id="magazineView"]',
    "한국경제TV": '//*[@id="divNewsContent"]',
    "디지털데일리": '//div[contains(concat(" ",normalize-space(@class)," ")," article_content ")]',
}
# Only consider alternate layouts when the primary body is absent.
ALTERNATE_BODIES = {
    "KBS": '//div[@class="view_con_text" and not(ancestor::*[@id="mailHtmlContents"])]',
    # A feature story has multiple paragraph blocks followed by a tip box.
    "노컷뉴스": ('//*[@id="pnlWrap"]//div[@class="sec_b"]/div[@class="con_b"]'
              '[div[@class="cb"] and div[@id="pnlJebo"]]'),
}
NON_BODY_CLASSES = {
    "국민일보": {"article_recommend", "origin_btn_wrap", "ad_wrap_content"},
    "이투데이": {"maj_list_wrap"},
    "매일경제": {"ai-tabs", "is_blind", "content-loginDashboard"},
    "전자신문": {"ad_newsroom1234"},
    "조선비즈": {"arcad", "arcad-wrapper", "dfpAd"},
    "KBS": {"artical-btm"},
    "뉴시스": {"article_photo"},
    "오마이뉴스": {"omn-photo"},
    "노컷뉴스": {"news-image", "fr-img-caption", "btn_lang", "news-related_n", "v_infotxt"},
    "한경비즈니스": {"util-audio-area", "figure-caption"},
    "디지털데일리": {"view_img", "favorite_news", "wcms_banner"},
}
NON_BODY_IDS = {
    "뉴시스": {"view_ad"},
    "오마이뉴스": {"dvCenterAd"},
    "노컷뉴스": {"divCommonRelated", "pnlJebo"},
    "디지털데일리": {"side_recom_news_list"},
}
NON_BODY_PATHS = {
    "노컷뉴스": './/div[@class="summary_l"]/div[ul//a]',
    "한경비즈니스": './/figure[.//img and not(.//table)]',
}

ARTICLE_PATHS = {
    **SCOPED_BODIES,
    "헤럴드경제": '//*[@id="articleText"]',
    "시사저널": '//div[@class="article-body"]',
    "연합뉴스": '//div[@class="story-news article"]',
    "머니투데이": '//*[@id="articleView"]',
    "동아일보": '//section[@class="news_view"]',
    "한국경제": '//*[@id="articletxt"]',
    "중앙일보": '//*[@id="article_body"]',
}


WOWTV_NOTICE = (
    "한국경제신문의 투자 전문 유료 플랫폼 '한경 프리미엄9'에 실린 기사입니다. "
    "한경 프리미엄9(www.hankyung.com/premium9)을 구독하시면 더 많은 주식 투자 기사를 찾아볼 수 있습니다."
)


def _is_premium9_link(link):
    try:
        url = urlsplit(link.get("href"))
    except ValueError:
        return False
    return (url.scheme in ("", "http", "https") and url.hostname == "www.hankyung.com"
            and url.path in ("/premium9", "/premium9/"))


def _remove_wowtv_subscriptions(node):
    # Only the standalone lead notice is safe to remove as a whole.
    for lead in node.xpath('./*[1][self::div]'):
        links = lead.xpath('.//a')
        if (links and all(link.get("href") and _is_premium9_link(link) for link in links)
                and all(item.tag in {"a", "strong", "span"} for item in lead.iterdescendants())
                and " ".join(lead.text_content().split()) == WOWTV_NOTICE):
            drop_excluded(lead)

    # A subscription link can share its parent with article paragraphs and tables.
    for link in node.xpath('.//a[@href]'):
        if "".join(link.text_content().split()) in {"구독", "구독하기"} and _is_premium9_link(link):
            # Keep the link's tail and a boundary between adjacent numbers.
            link.tail = " " + (link.tail or "")
            link.drop_tree()


def _body_nodes(doc, path):
    # An inert copy must neither qualify as a body nor make a visible one ambiguous.
    return doc.xpath(f"({path})[not(ancestor-or-self::template or ancestor-or-self::*[@hidden])]")


def article_element(data, publisher, *, doc=None):
    if doc is None:
        doc = fromstring(data.decode("utf-8", "replace"))
    nodes = _body_nodes(doc, ARTICLE_PATHS[publisher])
    if not nodes and publisher in ALTERNATE_BODIES:
        nodes = _body_nodes(doc, ALTERNATE_BODIES[publisher])
    if len(nodes) != 1:
        return None
    node = nodes[0]
    if publisher in SCOPED_BODIES:
        if publisher == "이데일리":
            edaily.remove_widgets(node)
        elif publisher == "한국경제TV":
            _remove_wowtv_subscriptions(node)
        if publisher in NON_BODY_PATHS:
            for item in node.xpath(NON_BODY_PATHS[publisher]):
                drop_excluded(item)
        excluded = NON_BODY_CLASSES.get(publisher, set())
        excluded_ids = NON_BODY_IDS.get(publisher, ())
        for item in node.xpath('.//*[@class or @id]'):
            if item.get("id") in excluded_ids or excluded.intersection(item.classes):
                drop_excluded(item)
    text = visible_text(node, separate_cells=publisher in SCOPED_BODIES)
    if publisher == "국민일보":
        text = text.partition("GoodNews paper ⓒ")[0].rstrip()
    return text


def verified_text(data, summary, publisher=None):
    if access_restricted(data):
        return None
    if publisher in SCOPED_BODIES:
        return check_text(article_element(data, publisher), summary)
    if publisher == "뉴스1":
        text = news1_text(data)
    else:
        text = extract(data, favor_precision=True, include_comments=False,
                       include_tables=True, deduplicate=False)
    result = check_text(text, summary)
    if result is None and publisher in ARTICLE_PATHS:
        result = check_text(article_element(data, publisher), summary)
    return result


RESTRICTED_TEXT = ("로그인 후 이용하실 수", "유료회원 전용 기사", "구독 후 읽을 수")


def check_text(text, summary, *, direct=False):
    if not text or "\x00" in text:
        return None
    body, preview = normalize(text), normalize(summary or "")
    if len(body) < max(150, len(preview) + 30):
        return None
    # Bylines, photo captions and punctuation can differ across the two editions.
    if not direct and not any(preview[i:i+32] in body for i in range(0, len(preview)-31, 4)):
        return None
    if any(marker in text for marker in RESTRICTED_TEXT):
        return None
    return text.strip()


def matches_listing(listed_title, summary, title, body):
    """Require evidence from both the existing headline and its preview."""
    return normalize(listed_title) == normalize(title) and check_text(body, summary) is not None


class Publisher:
    def __init__(self, host):
        self.origin = "https://" + host
        self.monitor_source = None
        self.session = requests.Session()
        self.session.headers["User-Agent"] = AGENT
        self.next_request = 0
        self.stopped = False
        self.retry_after = 0
        self.rules = None
        self.partial = False
        self.minutes = defaultdict(set)

    def get(self, url, redirects=2, *, validators=None):
        if self.stopped or not url.startswith(self.origin + "/"):
            raise PermissionError("stopped" if self.stopped else "outside_origin")
        if self.rules is None:
            if url != self.origin + "/robots.txt":
                raise PermissionError("rules_missing")
        elif not self.rules.can_fetch(url, AGENT):
            raise PermissionError("robots_denied")
        time.sleep(max(0, self.next_request - time.monotonic()))
        delay = self.rules.crawl_delay(AGENT) if self.rules else None
        spacing = max(0.8, float(delay or 0))
        self.next_request = time.monotonic() + spacing
        started = time.monotonic()
        try:
            response = self.session.get(url, timeout=(5, 12), allow_redirects=False,
                                        headers=dict(validators) if validators else None)
        except requests.RequestException as exc:
            telemetry.record(self.monitor_source, 0, spacing, elapsed=time.monotonic()-started,
                             timeout=isinstance(exc, requests.Timeout))
            raise
        elapsed = time.monotonic()-started
        if response.is_redirect and redirects and self.rules:
            telemetry.record(self.monitor_source, response.status_code, spacing, elapsed=elapsed)
            return self.get(urljoin(url, response.headers["Location"]), redirects - 1)
        if response.status_code in (403, 429, 503):
            self.stopped = True
            retry = response.headers.get("Retry-After", "")
            try:
                self.retry_after = int(retry) if retry.isdigit() else (
                    parsedate_to_datetime(retry).timestamp() - time.time())
            except (ValueError, TypeError, OverflowError):
                self.retry_after = 0
        telemetry.record(self.monitor_source, response.status_code, spacing,
                         self.retry_after if self.stopped else 0, elapsed=elapsed)
        if response.status_code == 304 and validators:
            return None
        if response.status_code != 200:
            raise ValueError(f"HTTP {response.status_code}")
        if validators is not None:
            validators.clear()
            for header, condition in (("ETag", "If-None-Match"), ("Last-Modified", "If-Modified-Since")):
                if response.headers.get(header):
                    validators[condition] = response.headers[header]
        return response.content

    def load_rules(self):
        rules = self.get(self.origin + "/robots.txt").decode("utf-8", "replace")
        if "user-agent:" not in rules.lower():
            raise PermissionError("rules_missing")
        self.rules = Protego.parse(rules)
        if (self.rules.crawl_delay(AGENT) or 0) > 5:
            raise PermissionError("site requires a slower dedicated schedule")

    def index(self, paths, publisher, earliest):
        self.load_rules()
        index = defaultdict(set)
        for path in paths:
            try:
                for title, stamp, url in read_feed(self.get(self.origin + path)):
                    if url.startswith(self.origin + "/"):
                        index[title, stamp.date()].add(url)
                        self.minutes[title, stamp].add(url)
            except (requests.RequestException, ValueError, etree.LxmlError) as exc:
                self.partial = True
                print(publisher, "feed unavailable", path, str(exc)[:100], flush=True)
                if self.stopped:
                    raise
        try:
            for title, date, url in archive_entries(self, publisher, earliest):
                index[normalize(title), date].add(url)
        except (requests.RequestException, ValueError, PermissionError, etree.LxmlError) as exc:
            if not index:
                raise
            self.partial = True
            print(publisher, "partial archive", str(exc)[:100], flush=True)
        if not index:
            raise ValueError("No dated news entries")
        return index


def persist(db, changes):
    collected_at = datetime.now(KST)
    with WRITE_LOCK, db.transaction(), db.cursor() as cur:
        cur.execute("SET LOCAL pipeline.processing_mode='BACKFILL'")
        cur.executemany("""UPDATE news.news_articles SET content_status=%s,
            content=%s, content_url=%s, content_checked_at=now(),
            content_fetched_at=%s
            WHERE id=%s AND content IS NULL""",
            [(status, text, url, collected_at if saved else None, article_id)
             for status, text, url, saved, article_id in changes])


def nearby(index, key, day):
    # Title edits are only a search hint. verified_text still requires preview evidence.
    if len(key) < 12:
        return set()
    matches = set()
    for (title, date), urls in index.items():
        if date == day and abs(len(title) - len(key)) <= len(key) * 0.35:
            if SequenceMatcher(None, key, title).ratio() >= 0.86:
                matches.update(urls)
    return matches


def collect(db, publisher, rows):
    host, *paths = FEEDS[publisher]
    site = Publisher(host)
    search = None
    counts = Counter()
    changes = []
    try:
        try:
            if publisher == "머니투데이":
                days = sorted({row[2].date() for row in rows}, reverse=True)
                paths += [day.strftime("/sitemap/news/%Y/%m/%d_1.xml") for day in days]
            if publisher in {"KBS", "중앙일보"}:
                days = sorted({row[2].date() for row in rows}, reverse=True)
                pattern = ("/sitemap/dailyNewsList/%Y%m%d.xml" if publisher == "KBS"
                           else "/sitemap/articles/%Y/%Y%m%d/")
                paths += [day.strftime(pattern) for day in days]
            embedded = {}
            if publisher in DATED:
                site.load_rules()
                index = defaultdict(set)
                days = {row[2].date() for row in rows}
                try:
                    for headline, when, link in dated_entries(site, publisher, days):
                        key = normalize(headline)
                        index[key, when.date()].add(link)
                        site.minutes[key,when.replace(second=0)].add(link)
                except (requests.RequestException, ValueError, PermissionError) as error:
                    print(publisher, "partial archive", error, flush=True)
                    site.partial = True
            else:
                index = site.index(paths, publisher, min(row[2].date() for row in rows))
            if publisher == "이데일리":
                days = {row[2].date() for row in rows}
                wanted = {normalize(row[1]) for row in rows}
                for headline, day, link, markup in edaily.editions(site, days):
                    key = normalize(headline)
                    index[key, day].add(link)
                    if key in wanted and markup:
                        embedded[link] = markup
        except (requests.RequestException, PermissionError, ValueError, etree.LxmlError) as exc:
            print(publisher, "feed error", str(exc)[:100], flush=True)
            index = None
        for number, (article_id, title, stamp, summary) in enumerate(rows, 1):
            if number % 100 == 0:
                print(publisher, f"{number}/{len(rows)}", dict(counts), flush=True)
            key = normalize(title)
            urls = index.get((key, stamp.date()), set()) if index else set()
            if not urls and index:
                urls = nearby(index, key, stamp.date())
            if not urls and publisher in SEARCH and site.rules and not site.stopped:
                try:
                    if search is None:
                        search = site if SEARCH[publisher][0] == host else Publisher(SEARCH[publisher][0])
                        if search is not site:
                            search.load_rules()
                    if search.rules and not search.stopped:
                        urls = lookup(search, site, publisher, title, stamp.date(), normalize)
                except (requests.RequestException, ValueError, PermissionError, etree.LxmlError):
                    site.partial = True
            if len(urls) > 1:
                precise = site.minutes.get((key, stamp))
                if precise:
                    urls = precise
            status = "no_match" if index and not site.partial else "feed_error"
            text = url = None
            if len(urls) > 1:
                status = "ambiguous"
            elif urls:
                url = next(iter(urls))
                try:
                    text = check_text(edaily.body_text(embedded.get(url)), summary)
                    if not text:
                        text = verified_text(site.get(url), summary, publisher)
                    status = "saved" if text else "unverified"
                except PermissionError:
                    status = "blocked"
                except (requests.RequestException, ValueError, etree.LxmlError):
                    status = "request_error"
            counts[status] += 1
            changes.append((status, text, url, bool(text), article_id))
            if len(changes) >= 100 or text:
                persist(db, changes)
                changes.clear()
        if changes:
            persist(db, changes)
        print(publisher, dict(counts), flush=True)
    finally:
        site.session.close()
        if search is not None and search is not site:
            search.session.close()


def backfill(db, retry=False, publisher=None):
    if publisher is not None and publisher not in FEEDS:
        return
    selected = [publisher] if publisher else list(FEEDS)
    groups = defaultdict(list)
    if publisher is None:
        db.execute("""UPDATE news.news_articles
        SET content_status='unsupported', content_checked_at=now()
        WHERE source='NAVER' AND content IS NULL AND content_status='pending'
        AND NOT (publisher=ANY(%s))""", (list(FEEDS),))
    for name, *row in db.execute("""SELECT publisher,id,title,published_at,summary
            FROM news.news_articles WHERE source='NAVER' AND content IS NULL
            AND publisher=ANY(%s) AND (%s OR content_status='pending')
            ORDER BY published_at DESC""", (selected, retry)):
        groups[name].append(row)
    with ThreadPoolExecutor(max_workers=6) as pool:
        jobs = [pool.submit(collect, db, publisher, rows) for publisher, rows in groups.items()]
        for job in jobs:
            job.result()
    print(dict(db.execute("""SELECT content_status,count(*) FROM news.news_articles
                           GROUP BY content_status""").fetchall()))


def retry_urls(db, publisher):
    """Recheck known original links after updating a publisher extractor."""
    if publisher is not None and publisher not in FEEDS:
        return
    names = [publisher] if publisher else list(ARTICLE_PATHS)
    for name in names:
        rows = db.execute('''SELECT id, summary, content_url FROM news.news_articles
            WHERE source='NAVER' AND publisher=%s AND content IS NULL
            AND content_url IS NOT NULL AND content_status IN ('unverified','request_error')''',
            (name,)).fetchall()
        if not rows:
            continue
        site = Publisher(FEEDS[name][0])
        saved = 0
        try:
            site.load_rules()
            for article_id, summary, url in rows:
                try:
                    body = verified_text(site.get(url), summary, name)
                except (requests.RequestException, ValueError, PermissionError, etree.LxmlError):
                    if site.stopped:
                        break
                    continue
                if body:
                    persist(db, [('saved', body, url, True, article_id)])
                    saved += 1
        except (requests.RequestException, ValueError, PermissionError) as error:
            print(name, 'retry unavailable', repr(error)[:100])
        finally:
            site.session.close()
        print(name, 'verified', saved, 'of', len(rows), flush=True)
