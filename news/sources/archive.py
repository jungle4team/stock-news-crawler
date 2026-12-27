"""Publisher archive pages with visible dated headlines."""
import re
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urljoin

from lxml.html import fromstring

SECTIONS = {
    "한경비즈니스": ["/business/all-news?page={}"],
    "스포츠서울": ["/life/economy?page={}"],
    "경향신문": [f"/economy/{desk}/articles?page={{}}" for desk in (
        "industry", "finance", "economy-general", "it-electronic", "auto",
        "market-trend", "real_estate", "venture-job")],
    "노컷뉴스": ["/news/industry?page={}", "/news/economy?page={}"],
    "부산일보": [f"/economy/{desk}/?page={{}}" for desk in ("corpo", "secur", "finance")],
    "YTN": ["/news/list.php?mcd=0102&page={}"],
    "연합뉴스TV": ["/news?ct=3&pageNo={}", "/news?ct=11&pageNo={}"],
    "뉴스웨이": ["/stock", "/industry", "/economy", "/finance"],
    "헤럴드경제": [f"/{section}?page={{}}" for section in ("stock","industry","economy","finance")],
    "디지털타임스": [f"/{section}?page={{}}" for section in ("industry","finance/stock","economy","finance/economy")],
    "데일리안": [f"/newslist?category2={code}&page={{}}" for code in (403,411,402,401,412,408,409,410)],
    "뉴시스": [f"/{section}/list?cid={cid}&scid={scid}&page={{}}"
             for section, cid, scid in (("money",15000,15001), ("business",13000,13001),
                                        ("economy",10400,10401), ("money",15000,10403),
                                        ("money",15000,15005), ("money",15000,15003),
                                        ("business",13000,10402), ("business",13000,10414),
                                        ("business",13000,10435), ("economy",10400,10405),
                                        ("economy",10400,10440), ("economy",10400,10410),
                                        ("business",13000,10433), ("business",13000,10408),
                                        ("money",15000,10441), ("money",15000,15002),
                                        ("money",15000,15004), ("money",15000,10404),
                                        ("money",15000,10416))],
    "서울경제": [f"/{section}?page={{}}" for section in (
        "market/domesticStock","market/general","business/corporation","business/it",
        "business/general","business/bio","market/ibDeal","finance/bank")],
    "블로터": ["/news/articleList.html?page={}&view_type=sm"],
    "아이뉴스24": [f"/list/{section}?page={{}}" for section in ("industry", "economy", "it")],
    "동아일보": ["/news/Economy/List?p={}"],
    "서울신문": ["/newsList/economy/?page={}"],
    "연합뉴스": [f"/{desk}/{{}}" for desk in (
        "market-plus/domestic-stock", "market-plus/financial-investment", "market-plus/report",
        "industry/electronics", "industry/automobile", "industry/industrial-enterprise",
        "industry/heavy-chemistry", "industry/bioindustry-health", "industry/energy-resource",
        "economy/finance", "economy/economic-policy", "market-plus/fund-etf",
        "market-plus/global-stock", "market-plus/all", "industry/all", "economy/all")],
    "디지털데일리": ["/news?page={}"],
    "파이낸셜뉴스": [f"/section/{section}?page={{}}" for section in
                  ("002001000", "002002000", "002004001", "002005001", "002005004",
                   "002005006", "002006000", "002008000", "002003000")],
    "전자신문": [f"/news/section.html?id1={section}&page={{}}" for section in
             ("10", "06", "03", "02", "17", "04", "60", "20")],
}


LAYOUTS = {
    "한경비즈니스": ('//h3[@class="news-tit"]/a[@href]', '../../p[@class="date"]'),
    "경향신문": ('//div/a[@title][contains(@href,"/article/")]', '../p[@class="date"]'),
    "부산일보": ('//li/p[@class="title"]/a[@href]', '../../p[@class="date"]'),
    "YTN": ('//div[@class="text_area"]/div[@class="title"]/a[@href]', '../../div[@class="info"]/div[@class="date"]'),
    "연합뉴스TV": ('//*[contains(@class,"article-webzine")]//div[@class="item-body"]/a[@class="title"]', '../span[@class="date"]'),
    "스포츠서울": ('//div[@class="card-body"]/h2/a[@href]', '../../div[@class="meta"]/p[@class="date"]'),
    "데일리안": ('//p[contains(@class,"listTitle")]/a[@href]', '../../div[contains(@class,"listSubtitle")]'),
    "디지털타임스": ('//p[@class="headline"]/a[@href]', '../../p[@class="byline"]'),
    "뉴시스": ('//ul[@class="articleList2"]//p[@class="tit"]/a[@href]', '../../p[@class="time"]'),
    "블로터": ('//div[@class="view-cont"]/h2/a[@href]', '../../descendant::em'),
    "아이뉴스24": ('//li[@class="list"]/div/a[@href]', '../time'),
    "서울신문": ('//a[@href][h2]', '../../div[@class="ArticleInfo"]/span[1]'),
}


def headlines(publisher, data):
    doc = fromstring(data.decode("utf-8"))
    if publisher == "노컷뉴스":
        for node in doc.xpath('//li/a[starts-with(@href,"/news/")]'):
            headings = node.xpath('./p/strong')
            dates = node.xpath('./p/b[@class="date"]')
            if headings and dates:
                yield node, headings[0], dates[0]
    elif publisher == "뉴스웨이":
        for node in doc.xpath('//article[contains(@class,"sectionMainLatest")]'):
            links = node.xpath('.//a[h4]')
            dates = node.xpath('.//*[contains(@class,"time-box")]')
            if links and dates:
                yield links[0], links[0].find("h4"), dates[0]
    elif publisher == "헤럴드경제":
        for stamp in doc.xpath('//div[@class="news_txt"]/span[@class="date"]'):
            titles = stamp.xpath('../p[contains(@class,"news_title")]')
            if titles:
                link = stamp.getparent().getparent()
                link.set("href", link.get("href").split("?")[0])
                yield link, titles[0], stamp
    elif publisher == "동아일보":
        for node in doc.xpath('//div[@class="news_body"]/h4/a[@href]'):
            stamp = re.search(r'/article/[^/]+/(\d{4})(\d{2})(\d{2})/', node.get("href"))
            if stamp:
                yield node, node, fromstring("<time>" + "-".join(stamp.groups()) + "</time>")
    elif publisher == "서울경제":
        for stamp in doc.xpath('//span[@data-svcdaytime]'):
            links = stamp.xpath('../../descendant::h2/a[@href]')
            if links:
                stamp.text = stamp.get("data-svcdaytime")
                yield links[0], links[0], stamp
    elif publisher in LAYOUTS:
        links, dates = LAYOUTS[publisher]
        for node in doc.xpath(links):
            stamp = [t for t in node.xpath(dates) if publisher == "데일리안" or re.search(r"[0-9]{4}[.-][0-9]{2}", t.text_content())]
            if stamp:
                yield node, node.find("h2") if publisher == "서울신문" else node, stamp[0]
    elif publisher == "연합뉴스":
        for node in doc.xpath('//ul[@class="list01"]//a[@class="tit-news"][@href]'):
            dates = node.xpath('../../span[@class="txt-time"]')
            if dates and "/view/AKR" in node.get("href"):
                yield node, node, dates[0]
    elif publisher == "디지털데일리":
        for node in doc.xpath('//p[@class="title"]/a[@href]'):
            byline = node.xpath('../../div[@class="byline"]')
            if byline:
                yield node, node, byline[0]
    elif publisher == "파이낸셜뉴스":
        for node in doc.xpath('//a[@class="article-list__link"]'):
            titles, dates = node.xpath('.//h3'), node.xpath('.//time')
            if titles and dates:
                yield node, titles[0], dates[0]
    elif publisher == "전자신문":
        for stamp in doc.xpath('//span[@class="date"]'):
            links = stamp.xpath('../../strong/a[@href]')
            if links:
                yield links[0], links[0], stamp


def archive_entries(site, publisher, earliest):
    for pattern in SECTIONS.get(publisher, []):
        previous = None
        for page in range(1, 301):
            if page % 50 == 0:
                print(publisher, "archive", pattern.format(page), flush=True)
            rows = []
            data = site.get(site.origin + pattern.format(1 + (page - 1)*20 if publisher == "동아일보" else page))
            for link, title, stamp in headlines(publisher, data):
                raw = stamp.text_content().strip().replace(".", "-")
                if publisher == "연합뉴스":
                    # YNA shows MM-DD. Use the dispatch ID for the year.
                    year = re.search(r"/AKR(\d{4})(\d{2})", link.get("href"))
                    if not year:
                        continue
                    rollover = year[2] == "12" and raw.startswith("01-")
                    raw = f"{int(year[1]) + rollover}-{raw}"
                    link.set("href", link.get("href").split("?")[0])
                match = re.search(r'\d{4}-\d{2}-\d{2}', raw)
                if not match and publisher == "데일리안" and "전" in raw:
                    raw = datetime.now(timezone(timedelta(hours=9))).date().isoformat()
                    match = re.search(r"\d{4}-\d{2}-\d{2}", raw)
                if not match:
                    continue
                url = urljoin(site.origin, link.get("href"))
                if url.startswith(site.origin + "/"):
                    rows.append((title.text_content(), date.fromisoformat(match[0]), url))
            if not rows or rows == previous:
                break
            yield from rows
            if max(row[1] for row in rows) < earliest:
                break
            previous = rows
