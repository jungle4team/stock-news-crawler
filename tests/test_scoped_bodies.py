"""Regression tests for pages where the news rail outweighs the actual article."""
import unittest
from unittest.mock import patch

from news.bodies import verified_text
from news.direct import read_article, read_page
from news.sources import edaily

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
    "KBS": '<div id="cont_newstext">{}</div>',
    "뉴시스": '<div class="viewer wide"><article>{}</article></div>',
    "오마이뉴스": '<div class="at_contents wide">{}</div>',
    "이데일리": '<div class="news_body wide">{}</div>',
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

    def test_kbs_preserves_lead_and_skips_tip_and_mail_copy(self):
        lead = "첫 문장에는 영업이익 120억원이 들어 있다."
        primary = WRAPPERS["KBS"].format("<!--start-->" + lead + "<br>" + BODY)
        tips = '<div class="artical-btm">■ 제보하기</div>'
        mail = '<div class="view_con_text">메일용 사본<br>' + BODY + '</div>'
        page = (HEAD + primary + tips + mail).encode()
        self.assertEqual(read_article(page, "KBS", TITLE), lead + "\n" + BODY.strip())
        legacy = '<div class="view_con_text">' + BODY + '</div>'
        self.assertEqual(read_article((HEAD + legacy).encode(), "KBS", TITLE), BODY.strip())
        only_mail = (HEAD + '<div id="mailHtmlContents">' + mail + '</div>').encode()
        self.assertEqual(read_page(only_mail, "KBS", TITLE), (TITLE, None))

    def test_kbs_tip_does_not_count_toward_minimum_length(self):
        tips = '<div class="artical-btm">■ 제보하기' + BODY + '</div>'
        for size in (137, 141, 150):
            with self.subTest(size=size):
                body = "가" * size
                page = (HEAD + WRAPPERS["KBS"].format(body + tips) + tips).encode()
                self.assertEqual(read_article(page, "KBS", TITLE), body if size == 150 else None)

    def test_text_immediately_after_embedded_elements_survives(self):
        inserts = {
            "뉴시스": (
                '<div id="view_ad">광고</div><div class="thumCont">'
                '<div class="article_photo thum">사진 설명</div></div>'
            ),
            "오마이뉴스": (
                '<figure class="omn-photo">사진 설명</figure>'
                '<!--광고 시작--><div id="dvCenterAd">광고</div><!--광고 끝-->'
            ),
            "이데일리": (
                '<table><tr><td class="caption">사진 설명</td></tr></table>'
                '<div class="gg_textshow">광고</div>70평에서<br>'
                '<div id="view_ad02">광고</div>30평 또는<br>'
                '<div id="view_ad01"><iframe></iframe>광고</div>'
            ),
        }
        for name, insert in inserts.items():
            with self.subTest(name=name):
                body = insert + "24평을 예로 들었다.<br>" + BODY
                page = (HEAD + WRAPPERS[name].format(body) + RAIL).encode()
                prefix = "70평에서\n30평 또는\n" if name == "이데일리" else ""
                expected = prefix + "24평을 예로 들었다.\n" + BODY.strip()
                self.assertEqual(read_article(page, name, TITLE), expected)
                self.assertEqual(verified_text(page, BODY[:50], name), expected)
                if name == "이데일리":
                    self.assertEqual(edaily.body_text(body), expected)
