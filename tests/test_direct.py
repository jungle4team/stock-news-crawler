import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch

from news.bodies import KST, check_text, nearby, normalize
from news.classification.sections import article_section
from news.sources.press_search import lookup, results
from news.direct import read_article, enqueue


class DirectTests(unittest.TestCase):
    @patch("news.direct.listings")
    def test_discovery_does_not_need_naver(self, listings):
        now = datetime(2026, 12, 27, 11, tzinfo=KST)
        site = MagicMock(origin="https://paper.example")
        listings.return_value = [
            ("반도체 산업 동향", now, site.origin + "/1"),
            ("금리와 증시", now, "https://elsewhere.example/2"),
            ("주말 영화 추천", now, site.origin + "/3")]
        self.assertEqual(enqueue(MagicMock(), site, "신문", now), 2)

    @patch("news.direct.extract")
    def test_body_without_summary_still_checks_headline_and_paywall(self, extract):
        text = "연구 개발과 수출이 늘었다. " * 22
        extract.return_value = text
        title = "수출 증가 원인 분석"
        page = f"<html><title>{title}</title></html>".encode()
        self.assertEqual(read_article(page, "신문", title), text.strip())
        self.assertIsNone(read_article(page, "신문", "같은 날짜 다른 기사"))
        self.assertIsNone(read_article(page + b' "isAccessibleForFree": false', "신문", title))
        self.assertIsNone(check_text(text, None))

    def test_title_edits_require_same_day(self):
        title = normalize("내년 전기차 시장 전망과 생산 동향")
        index = {(title, 1): {"url"}}
        self.assertEqual(nearby(index, title+"은", 1), {"url"})
        self.assertFalse(nearby(index, title+"은", 2))

    def test_only_publisher_section_controls_selection(self):
        url = "https://example.org/news"
        economy = '<meta property="article:section" content="산업"><h1>다가오는 봄</h1>'
        sport = '<meta property="article:section" content="스포츠"><h1>삼성전자 주가</h1>'
        self.assertEqual(article_section("신문", url, economy.encode()), "산업")
        self.assertIsNone(article_section("신문", url, sport.encode()))
        self.assertIsNone(article_section("신문", url, b"<h1>Economy</h1>"))
        self.assertTrue(article_section("데일리안", url, b"<title>Test</title>"))
        self.assertTrue(article_section("더팩트", "https://news.tf.co.kr/read/economy/1.htm", b""))
        self.assertIsNone(article_section("더팩트", "https://news.tf.co.kr/read/life/1.htm", b"<html/>"))

    def test_search_limits_date_and_domain(self):
        site = MagicMock(origin="https://www.mk.co.kr")
        title = "다시 열린 하늘길에 모이는 사람들"
        link = site.origin + "/news/business/1234"
        row = '<li><a href="{}"><h3 class="news_ttl">' + title + '</h3></a><time>{}</time></li>'
        site.get.return_value = (row.format(link, "2026-12-15") +
             row.format(link + "5", "2026-12-16") +
             row.format("https://example.com/news/item", "2026-12-15")).encode()
        day = datetime(2026,12,15).date()
        self.assertEqual(lookup(site, site, "매일경제", title, day, normalize), {link})
        self.assertEqual(list(results(site.get.return_value, "매일경제", site.origin, day)), [(title, link)])

    def test_paywall_legacy(self):
        from news.bodies import verified_text
        self.assertIsNone(verified_text(b'{"isAccessibleForFree":false}', "sample"))

    def test_macro_uses_sections_not_title(self):
        for label in ("국제경제", "세계경제", "금융", "통화정책", "국제유가", "원자재",
                      "비철금속", "에너지/자원", "외교·안보", "국제정세", "국제", "세계"):
            page = f'<meta property="article:section" content="{label}">'.encode()
            self.assertEqual(article_section("신문", "https://paper/article", page), label)
        html = '<meta property="article:section" content="국제스포츠"><h1>원자재와 금융</h1>'
        self.assertIsNone(article_section("신문", "https://paper/article", html.encode()))
        self.assertEqual(article_section("매일경제", "https://www.mk.co.kr/news/world/1", b""), "world")

    def test_dedicated_desk_overrides_mixed_feed(self):
        from news.classification.sections import listing_label
        for name, path, label in (
            ("뉴스1", "/api/feeds/news-sitemap/section/diplomacy", "외교"),
            ("연합뉴스", "/industry/energy-resource/{}", "에너지/자원"),
            ("한국경제TV", "/NewsCenter/News/NewsList?subMenu=international&menuSeq=587", "국제"),
            ("디지털타임스", "/world/national?page={}", "국제경제"),
            ("뉴스1", "/api/feeds/news-sitemap/section/finance", "금융"),
        ):
            self.assertEqual(listing_label(name,path), label)
            self.assertEqual(article_section(name,"https://host/article",b"",label),label)

    def test_energy_listing_uses_dispatch_year(self):
        from news.direct import section_rows
        data = b'''<ul class="list01"><li><div>
            <a class="tit-news" href="/view/AKR202612310123?from=energy">Headline</a>
            </div><span class="txt-time">01-01 01:05</span></li></ul>'''
        site = MagicMock(origin="https://www.yna.co.kr")
        now = datetime(2027,1,1,2,tzinfo=KST)
        times = {}
        stamp = now.replace(hour=1, minute=5)
        url = site.origin + "/view/AKR202612310123"
        self.assertEqual(list(section_rows(site, "연합뉴스", data, now, times=times)),
                         [("Headline", stamp, url)])
        self.assertEqual(times[url, stamp], ("LISTING_INFERRED_YEAR", "MINUTE"))
