"""Regression tests for pages where the news rail outweighs the actual article."""
import unittest
from unittest.mock import patch

from news.bodies import verified_text
from news.direct import read_article

HEAD = '<title>기업의 분기 실적 발표</title>'
TITLE = "기업의 분기 실적 발표"
BODY = "회사는 분기 매출 1,000억 원과 영업이익 감소율 3.5%를 공시했다. " * 10
RAIL = '<div class="maj_list_wrap"><dd>' + "다른 회사의 인기 기사 " * 90 + '</dd></div>'
WRAPPERS = {
    "국민일보": '<div id="articleBody">{}</div>',
    "이투데이": '<div class="extra articleView">{}</div>',
    "매일경제": '<div class="news_cnt_detail_wrap more">{}</div>',
    "전자신문": '<div id="articleBody">{}</div>',
    "조선비즈": '<section class="article-body">{}</section>',
}


class ScopedBodyTests(unittest.TestCase):
    def test_rail_never_rescues_missing_short_or_ambiguous_article(self):
        for name, wrapper in WRAPPERS.items():
            for html in ("", wrapper.format(TITLE), wrapper.format(BODY) * 2):
                with self.subTest(name=name, size=len(html)):
                    page = (HEAD + html + RAIL).encode()
                    with patch("news.direct.extract", return_value=BODY) as fallback:
                        self.assertIsNone(read_article(page, name, TITLE))
                        fallback.assert_not_called()
                    with patch("news.bodies.extract", return_value=BODY):
                        self.assertIsNone(verified_text(page, BODY[:50], name))

    def test_preserves_content_and_checks_preview(self):
        for name, wrapper in WRAPPERS.items():
            with self.subTest(name=name):
                page = (HEAD + RAIL + wrapper.format(BODY + '<script>junk</script>')).encode()
                self.assertEqual(read_article(page, name, TITLE), BODY.strip())
                self.assertEqual(verified_text(page, BODY[:50], name), BODY.strip())
                self.assertIsNone(verified_text(page, "전혀 다른 사건의 요약문" * 4, name))
                self.assertIsNone(read_article(page, name, "무관한 기사 제목"))
                self.assertIsNone(read_article(page + b' "isAccessibleForFree": false', name, TITLE))

    def test_kmib_inline_cards_and_footer_do_not_pad_short_body(self):
        html = ('짧은 본문<div class="article_recommend flex">' + BODY +
                '</div><div class="origin_btn_wrap">기타</div><br>GoodNews paper ⓒ' + BODY)
        page = (HEAD + WRAPPERS["국민일보"].format(html) + RAIL).encode()
        self.assertIsNone(read_article(page, "국민일보", TITLE))

    def test_summary_tabs_and_table(self):
        html = BODY + '<div class="ai-tabs open">JUNK</div><table><tr><th>금액</th><td>12억원</td></tr></table>'
        page = (HEAD + WRAPPERS["매일경제"].format(html)).encode()
        text = read_article(page, "매일경제", TITLE)
        self.assertNotIn("JUNK", text)
        self.assertIn("금액 12억원", text)
