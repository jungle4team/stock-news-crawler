import json
import unittest
from datetime import datetime
from unittest.mock import Mock, patch

from protego import Protego

from news.sources.archive import archive_entries
from news.bodies import KST, Publisher, collect, normalize, read_feed, verified_text


class BodyTests(unittest.TestCase):
    def test_namespaces_and_korean_date(self):
        data = b"""<urlset xmlns='urn:site' xmlns:n='urn:news'>
        <url><loc>https://www.yna.co.kr/view/123</loc><n:news>
        <n:title>A &amp; B</n:title>
        <n:publication_date>2026-12-01T15:01:39Z</n:publication_date>
        </n:news></url></urlset>"""
        self.assertEqual(list(read_feed(data)), [
            ("ab", datetime(2026, 12, 2, 0, 1, tzinfo=KST), "https://www.yna.co.kr/view/123")
        ])

    def test_body_is_longer_and_matches_preview(self):
        summary = "기존에 저장한 뉴스 요약문은 해당 기사의 첫 문장과 일치하는지 확인하는 용도로 사용한다."
        text = summary + " 이 문장은 원문에서만 확인할 수 있는 추가 내용이다." * 10
        payload = {"props": {"pageProps": {"articleView": {"contentArrange": [
            {"type": "photo", "content": "CAPTION"},
            {"type": "text", "content": text}
        ]}}}}
        data = f'<script id="__NEXT_DATA__">{json.dumps(payload)}</script>'.encode()
        self.assertEqual(verified_text(data, summary, "뉴스1"), text)
        self.assertIsNone(verified_text(data, text, "뉴스1"))
        self.assertIsNone(verified_text(data, "다른기사" * 20, "뉴스1"))
        self.assertIsNone(verified_text(data, "", "뉴스1"))

    @patch("news.bodies.extract", return_value=None)
    def test_fallback_stays_inside_article(self, extract):
        preview = "요약문과 기사 본문을 비교하여 어느 위치에서 일치하는지 확인하는 데 쓰는 문장이다."
        body = preview + "추가 본문입니다." * 25
        data = f'<nav>MENU</nav><div id="articletxt">{body}<script>HIDDEN</script></div>'
        self.assertEqual(verified_text(data.encode(), preview, "한국경제"), body)

    def test_blocks_redirect_and_disallowed_paths(self):
        site = Publisher("www.yna.co.kr")
        site.rules = Protego.parse("User-agent: *\nDisallow: /private/")
        site.session.get = Mock(return_value=Mock(is_redirect=True, headers={
            "Location": "https://n.news.naver.com/mnews/article/000/1"}))
        with self.assertRaises(PermissionError):
            site.get(site.origin + "/private/news")
        with self.assertRaises(PermissionError):
            site.get(site.origin + "/view/123")
        site.session.get.assert_called_once()

    def test_archive_stops_when_page_repeats(self):
        site = Mock(origin="https://www.ddaily.co.kr")
        site.get.return_value = b"""<li><p class="title"><a href="/page/view/123">Example</a></p>
            <div class="byline">Author | 2026-12-27 19:10:59</div></li>"""
        day = datetime(2026, 12, 27).date()
        self.assertEqual(list(archive_entries(site, "디지털데일리", day)), [
            ("Example", day, site.origin + "/page/view/123")])
        self.assertEqual(site.get.call_count, 2)

    @patch("news.bodies.persist")
    @patch("news.bodies.Publisher")
    def test_multiple_links_without_time_match(self, factory, persist):
        stamp = datetime(2026, 12, 27, 12, tzinfo=KST)
        site = factory.return_value
        site.index.return_value = {(normalize("제목"), stamp.date()): {"url1", "url2"}}
        site.minutes = {}
        collect(Mock(), "연합뉴스", [(1, "제목", stamp, "요약")])
        site.get.assert_not_called()
        self.assertEqual(persist.call_args.args[1][0][0], "ambiguous")


if __name__ == "__main__":
    unittest.main()
