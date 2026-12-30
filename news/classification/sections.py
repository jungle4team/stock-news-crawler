"""Use only publisher taxonomy, never the headline or body."""
import json
import re

from lxml.html import fromstring
from news.publication import precision
from news.classification.categories import LEGACY_GROUP, category_for, path_label

# These inputs are restricted to the requested desks in direct.listings.
DEDICATED = {"디지털데일리", "스포츠서울", "경향신문", "노컷뉴스", "부산일보", "YTN", "연합뉴스TV",
             "헤럴드경제", "데일리안", "디지털타임스", "세계일보", "한국경제TV", "뉴스1", "뉴스웨이"}


def article_section(name, url, data, listing_section=None):
    path = path_label(name, url)
    if not data:
        return listing_section or path
    doc = fromstring(data.decode("utf8", "replace"))
    labels = doc.xpath('//meta[starts-with(@property,"article:section") or '
                       '@property="article:category" or @name="content_category" or '
                       '@name="categoryname" or @property="dd:category"]/@content | '
                       '//*[@class="category-name" or @class="article_location" or '
                       '@class="breadcrumb"]//a/text()')
    for script in doc.xpath('//script[@type="application/ld+json"]/text()'):
        try:
            obj = json.loads(script)
        except ValueError:
            continue
        for item in obj if isinstance(obj, list) else [obj]:
            if isinstance(item, dict) and item.get("articleSection"):
                value = item["articleSection"]
                labels.extend(value if isinstance(value, list) else [value])
    for label in labels:
        if isinstance(label, str) and category_for(label):
            return label.strip()
    if listing_section or path:
        return listing_section or path
    if name in DEDICATED:
        return LEGACY_GROUP
    return None


def published_time(data, fallback, source=None, resolution=None):
    from datetime import datetime
    doc = fromstring(data.decode("utf8", "replace"))
    stamp = doc.xpath('string(//meta[@property="article:published_time"]/@content)')
    try:
        parsed = datetime.fromisoformat(stamp)
    except ValueError:
        return fallback, source, resolution
    if parsed.tzinfo:
        return parsed, 'ARTICLE_META', precision(stamp)
    return fallback, source, resolution

# Dedicated feeds supplement the mixed news sitemaps. Labels refer to the
# publisher's listing, not a prediction about an individual article.
EXTRA_FEEDS = {
    "세계일보": {"/Articles/RSSList/segye_international.xml": "국제"},
    "시대신문": {"/sitemap/www/world.xml": "세계"},
    "뉴스1": {f"/api/feeds/news-sitemap/section/{key}": label
            for key, label in (("world", "국제"), ("diplomacy", "외교"))},
}
EXTRA_LISTS = {
    "노컷뉴스": {"/news/world?page={}": "국제"},
    "헤럴드경제": {"/world?page={}": "국제"},
    "YTN": {"/news/list.php?mcd=0104&page={}": "국제"},
    "디지털타임스": {"/world/national?page={}": "국제경제", "/world/money?page={}": "국제금융",
                "/world?page={}": "국제"},
    "경향신문": {f"/world/{desk}/articles?page={{}}": "국제" for desk in (
        "world-general", "america", "asia-australia", "china", "europe-russia",
        "japan", "mideast-africa")},
    "데일리안": {f"/newslist?category2={code}&page={{}}": "세계"
              for code in (701,702,705,706,707)},
    "연합뉴스": {"/industry/energy-resource/{}": "에너지/자원",
              "/economy/finance/{}": "금융", "/politics/diplomacy/{}": "외교"},
}


ADDITIONAL_DESKS = {"politics": "정치", "society": "사회", "science": "과학",
                    "it": "IT", "culture": "문화", "entertainment": "연예"}
EXTRA_FEEDS["뉴스1"].update({"/api/feeds/news-sitemap/section/" + key: label
    for key, label in (("politics","정치"),("society","사회"),("it-science","IT·과학"),
                       ("life-culture","생활·문화"),("entertain","연예"))})
EXTRA_FEEDS["세계일보"].update({f"/Articles/RSSList/segye_{key}.xml": label
    for key, label in (("politic","정치"),("society","사회"),("culture","문화"),("entertainment","연예"))})
EXTRA_FEEDS["시대신문"].update({f"/sitemap/www/{key}.xml": ADDITIONAL_DESKS[key]
                              for key in ("politics","society","culture")})
for paper, keys in (("헤럴드경제", ("politics","society","it","entertainment")),
                    ("디지털타임스", ("politics","society","science","culture"))):
    EXTRA_LISTS[paper].update({f"/{key}?page={{}}": ADDITIONAL_DESKS[key] for key in keys})
EXTRA_LISTS["노컷뉴스"].update({"/news/politics?page={}":"정치","/news/society?page={}":"사회"})
EXTRA_LISTS["YTN"].update({f"/news/list.php?mcd={code}&page={{}}": label for code,label in
                          (("0101","정치"),("0103","사회"),("0105","과학"),("0106","문화"))})
for desk, label, sections in (
    ("politics","정치",("assembly","election","politics-general","president")),
    ("national","사회",("court-law","education","gender","health-welfare","incident","labor","media","national-general")),
    ("culture","문화",("art-architecture","book","culture-general","movie","performance","popular_music","religion","scholarship-heritage","tv"))):
    EXTRA_LISTS["경향신문"].update({f"/{desk}/{sub}/articles?page={{}}": label for sub in sections})
for label, codes in (("정치",(201,202,205,206,207,208)),("사회",(301,302,303,304,305,306,307,308)),
                     ("IT",(501,503,504,505,506,507)),("과학",(502,)),("문화",(608,609)),("연예",(801,802,803,804,805))):
    EXTRA_LISTS["데일리안"].update({f"/newslist?category2={code}&page={{}}": label for code in codes})


def listing_label(name, path):
    extra = EXTRA_FEEDS.get(name, {}).get(path) or EXTRA_LISTS.get(name, {}).get(path)
    if extra:
        return extra
    if name == "연합뉴스TV":
        for code, label in (("2","정치"),("4","사회"),("7","문화·연예"),("3","경제"),("11","증권")):
            if path.startswith(f"/news?ct={code}&"):
                return label
    if name == "한국경제TV":
        for sub, label in (("stock","증권"),("economy","경제"),("init","산업")):
            if f"subMenu={sub}&" in path:
                return label
    if "subMenu=international&" in path or path.startswith("/news?ct=6&"):
        return "국제"
    if "category2=409&" in path:
        return "글로벌경제"
    if ("subMenu=finance&" in path or "category2=402&" in path
            or re.search(r"/finance(?:[.?/]|$)", path)):
        return "금융"
    if "category2=403&" in path or "/stock" in path:
        return "증권"
    if "/industry" in path or "category2=411&" in path:
        return "산업"
    if "/economy" in path or "segye_economy" in path or "mcd=0102" in path:
        return "경제"
    return None
