"""Regression tests for pages where the news rail outweighs the actual article."""
import unittest
from unittest.mock import patch

from news.bodies import article_element, verified_text
from news.direct import read_article, read_page
from news.sources import edaily

HEAD = '<title>기업의 분기 실적 발표</title>'
TITLE = "기업의 분기 실적 발표"
BODY = "회사는 분기 매출 1,000억 원과 영업이익 감소율 3.5%를 공시했다. " * 10
RAIL = '<div class="maj_list_wrap"><dd>' + "다른 회사의 인기 기사 " * 90 + '</dd></div>'
WOWTV_NOTICE = (
    '<div>한국경제신문의 투자 전문 유료 플랫폼 '
    '<a href="http://www.hankyung.com/premium9"><strong>\'<span>한경 프리미엄9</span>\'</strong></a>'
    '에 실린 기사입니다. <a href="http://www.hankyung.com/premium9"><span><strong>한경 프리미엄9</strong></span></a>'
    '(www.hankyung.com/premium9)을 구독하시면 더 많은 주식 투자 기사를 찾아볼 수 있습니다.</div>'
)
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
    "노컷뉴스": '<div id="pnlContent">{}</div>',
    "한경비즈니스": '<div id="magazineView" class="article-body">{}</div>',
    "한국경제TV": '<div id="divNewsContent">{}</div>',
    "디지털데일리": '<div class="article_content wide">{}</div>',
}


class ScopedBodyTests(unittest.TestCase):
    def test_template_links_cannot_pad_short_body_or_match_preview(self):
        lead = '합성 기업이 해외에 공급한 제품의 판매가 늘었다고 밝혔다. 공장 가동률도 높아지면서 수익성이 개선됐다.'
        titles = [f'인기 기사 {i} 같은 매체에서 오늘의 주요 기사 보기 12:34' for i in range(6)]
        rail = '<template><ul>' + ''.join(f'<li>{title}</li>' for title in titles) + '</ul></template>'
        for name in ('디지털데일리', '이데일리'):
            with self.subTest(name=name):
                short = (HEAD + WRAPPERS[name].format(lead + rail)).encode()
                self.assertIsNone(read_article(short, name, TITLE))
                self.assertIsNone(verified_text(short, lead, name))
                markup = rail + '바로 뒤 문장<br>' + BODY
                page = (HEAD + WRAPPERS[name].format(markup)).encode()
                expected = '바로 뒤 문장\n' + BODY.strip()
                self.assertEqual(read_article(page, name, TITLE), expected)
                self.assertEqual(verified_text(page, BODY[:50], name), expected)
                self.assertIsNone(verified_text(page, titles[0] + titles[1], name))
                if name == '이데일리':
                    self.assertEqual(edaily.body_text(markup), expected)

    def test_hidden_or_template_copy_cannot_be_the_article(self):
        name = '디지털데일리'
        wrapper = WRAPPERS[name]
        for hidden in ('<template>' + wrapper.format(BODY) + '</template>',
                       '<div hidden>' + wrapper.format(BODY) + '</div>',
                       '<div hidden class="article_content">' + BODY + '</div>'):
            for visible in ('', wrapper.format('실제 본문<br>' + BODY)):
                with self.subTest(hidden=hidden[:30], visible=bool(visible)):
                    page = (HEAD + hidden + visible).encode()
                    expected = '실제 본문\n' + BODY.strip() if visible else None
                    self.assertEqual(read_article(page, name, TITLE), expected)
                    self.assertEqual(verified_text(page, BODY[:50], name), expected)

    def test_wowtv_standalone_notice_cannot_supply_length_or_preview(self):
        name = '한국경제TV'
        preview = '한경 프리미엄9(www.hankyung.com/premium9)을 구독하시면 더 많은 주식 투자 기사를 찾아볼 수 있습니다.'
        for body, expected in ((BODY, BODY.strip()), (BODY[:105], None)):
            page = (HEAD + WRAPPERS[name].format(WOWTV_NOTICE + '<br>' + body)).encode()
            with self.subTest(size=len(body), path='direct'):
                self.assertEqual(read_page(page, name, TITLE), (TITLE, expected))
            with self.subTest(size=len(body), path='repair'):
                self.assertEqual(verified_text(page, BODY[:50], name), expected)
            with self.subTest(size=len(body), path='notice'):
                self.assertIsNone(verified_text(page, preview, name))

    def test_wowtv_notice_with_linked_address(self):
        name = '한국경제TV'
        notice = (
            '<div>한국경제신문의 투자 전문 유료 플랫폼<strong> '
            '<a href="http://www.hankyung.com/premium9"><span>\'한경 프리미엄9\'</span></a></strong>'
            '에 실린 기사입니다. <strong><a href="https://www.hankyung.com/premium9">'
            '<span>한경 프리미엄9</span></a></strong>'
            '<a href="http://www.hankyung.com/premium9">(www.hankyung.com/premium9)</a>'
            '을 구독하시면 더 많은 주식 투자 기사를 찾아볼 수 있습니다.</div>'
        )
        for body, expected in ((BODY, BODY.strip()), (BODY[:105], None)):
            page = (HEAD + WRAPPERS[name].format(notice + '<br>' + body)).encode()
            with self.subTest(size=len(body), path='direct'):
                self.assertEqual(read_page(page, name, TITLE), (TITLE, expected))
            with self.subTest(size=len(body), path='repair'):
                self.assertEqual(verified_text(page, BODY[:50], name), expected)

        mixed = notice.replace('https://www.hankyung.com', 'https://other.invalid')
        page = (HEAD + WRAPPERS[name].format(mixed + '<br>' + BODY)).encode()
        _, text = read_page(page, name, TITLE)
        self.assertIn('한경 프리미엄9', text)
        self.assertEqual(verified_text(page, BODY[:50], name), text)

    def test_wowtv_keeps_premium9_citations_and_mixed_notice(self):
        name = '한국경제TV'
        citation = '연구팀은 <a href="http://www.hankyung.com/premium9">한경 프리미엄9</a> 조사 결과를 인용했다.'
        for markup, kept in (
            ('한경 프리미엄9의 이용자가 늘었다.', '한경 프리미엄9의 이용자가 늘었다.'),
            (citation, '연구팀은 한경 프리미엄9 조사 결과를 인용했다.'),
            (WOWTV_NOTICE.removesuffix('</div>') + '첫 매출은 120억원이다.</div>', '첫 매출은 120억원이다.'),
            (WOWTV_NOTICE.removesuffix('</div>') + '<p>첫 매출은 120억원이다.</p>'
             '<table><tr><th>이익</th><td>30억원</td></tr></table></div>', '첫 매출은 120억원이다.\n이익 30억원'),
        ):
            with self.subTest(kept=kept):
                page = (HEAD + WRAPPERS[name].format(markup + '<br>' + BODY)).encode()
                _, text = read_page(page, name, TITLE)
                self.assertIn(kept + '\n' + BODY.strip(), text)
                self.assertEqual(verified_text(page, BODY[:50], name), text)

    def test_wowtv_subscription_does_not_remove_mixed_text_or_table(self):
        link = '<a href="https://www.hankyung.com/premium9?src=news"><strong>구독하기</strong></a>'
        mixed = ('<div><p>첫 문단의 임금은 260만원이다.</p>'
                 '<table><tr><th>수당</th><td>260만원</td></tr></table>'
                 + link + '바로 뒤 문장</div><p>' + BODY + '</p>')
        expected = '첫 문단의 임금은 260만원이다.\n수당 260만원\n바로 뒤 문장\n' + BODY.strip()
        page = (HEAD + WRAPPERS['한국경제TV'].format(mixed)).encode()
        self.assertEqual(read_page(page, '한국경제TV', TITLE), (TITLE, expected))
        self.assertEqual(verified_text(page, BODY[:50], '한국경제TV'), expected)

    def test_wowtv_only_discards_recognized_subscription_links(self):
        for href, label, kept in (
            ('http://www.hankyung.com/premium9', '구독', False),
            ('//www.hankyung.com/premium9/#offer', '구독 하기', False),
            ('https://www.hankyung.com/premium9', '구독 서비스 가격 인상', True),
            ('https://www.hankyung.com/premium99', '구독', True),
            ('https://other.invalid/premium9', '구독', True),
            ('https://other.invalid/?next=//www.hankyung.com/premium9', '구독', True),
            ('https://[invalid', '구독', True),
        ):
            with self.subTest(href=href, label=label):
                link = f'<a href="{href}">{label}</a>'
                if not kept:
                    link = '<span>' + link + '</span>'
                markup = '<div>매출 1200' + link + '2025년 전망</div>' + BODY
                page = (HEAD + WRAPPERS['한국경제TV'].format(markup)).encode()
                expected = '매출 1200' + (label if kept else ' ') + '2025년 전망\n' + BODY.strip()
                self.assertEqual(read_article(page, '한국경제TV', TITLE), expected)
                self.assertEqual(verified_text(page, BODY[:50], '한국경제TV'), expected)

    def test_wowtv_subscription_does_not_pad_short_body(self):
        link = '<a href="https://www.hankyung.com/premium9">구독하기</a>'
        for size in (149, 150):
            with self.subTest(size=size):
                body = '가' * size
                page = (HEAD + WRAPPERS['한국경제TV'].format('<div>' + body + link + '</div>')).encode()
                expected = body if size == 150 else None
                self.assertEqual(read_article(page, '한국경제TV', TITLE), expected)
                self.assertEqual(verified_text(page, body[:45], '한국경제TV'), expected)

    def test_removed_inline_text_and_photo_containers(self):
        for name, fragment, result in (
            ("매일경제", '삼성<span class="is_blind">새 창</span>전자 주가', "삼성전자 주가"),
            ("노컷뉴스", '삼성<a class="btn_lang">번역</a>전자 주가', "삼성전자 주가"),
            ("국민일보", '주가 5만<span class="ad_wrap_content"></span>2000원', "주가 5만2000원"),
            ("뉴시스", '5<span id="view_ad"></span>만', "5만"),
            ("국민일보", '1<span class="ad_wrap_content"><img></span>2', "1\n2"),
            ("매일경제", '1<span class="is_blind"><div>광고</div></span>2', "1\n2"),
            ("오마이뉴스", '매출 1200<span class="omn-photo"><img>사진</span>2025년', "매출 1200\n2025년"),
            ("노컷뉴스", '매출 1200<span class="news-image fr-img-caption">사진</span>2025년', "매출 1200\n2025년"),
        ):
            with self.subTest(name=name, fragment=fragment):
                page = (HEAD + WRAPPERS[name].format(fragment + "<br>" + BODY)).encode()
                expected = result + "\n" + BODY.strip()
                self.assertEqual(article_element(page, name), expected)
                self.assertEqual(read_page(page, name, TITLE), (TITLE, expected))
                self.assertEqual(verified_text(page, BODY[:50], name), expected)

    def test_center_and_hidden_inline_in_page_and_edition(self):
        markup = '매출 1200<center>표 제목</center>2025년<br>5<span hidden>안내</span>만원<br>' + BODY
        expected = "매출 1200\n표 제목\n2025년\n5만원\n" + BODY.strip()
        for name in ("KBS", "이데일리"):
            with self.subTest(name=name):
                page = (HEAD + WRAPPERS[name].format(markup)).encode()
                self.assertEqual(read_page(page, name, TITLE), (TITLE, expected))
                self.assertEqual(verified_text(page, BODY[:50], name), expected)
        self.assertEqual(edaily.body_text(markup), expected)

    def test_block_boundaries_preserve_numbers_and_inline_units(self):
        markup = ('<ul><li>1분기 매출 100</li><li>200억원 영업이익</li></ul>'
                  '목표가는 52000<p>3분기부터 적용</p>'
                  '단위 2025<table><tr><td>260만원</td></tr></table>'
                  '<h4>전망 2027</h4><blockquote>30조원 규모</blockquote>'
                  '<strong>5만</strong><span>2000</span>원 <em>-3.5</em>%<br>' + BODY)
        expected = ('1분기 매출 100\n200억원 영업이익\n목표가는 52000\n3분기부터 적용\n'
                    '단위 2025\n260만원\n전망 2027\n30조원 규모\n5만2000원 -3.5%\n' + BODY.strip())
        for name, wrapper in WRAPPERS.items():
            with self.subTest(name=name):
                page = (HEAD + wrapper.format(markup)).encode()
                self.assertEqual(read_page(page, name, TITLE), (TITLE, expected))
                self.assertEqual(verified_text(page, BODY[:50], name), expected)
        self.assertEqual(edaily.body_text(markup), expected)

    def test_removed_blocks_separate_surrounding_text(self):
        for name, widget in (
            ("디지털데일리", '<div class="view_img"><img></div>'),
            ("노컷뉴스", '<span class="news-image fr-img-caption">사진</span>'),
            ("한경비즈니스", '<figure><img></figure>'),
            ("뉴시스", '<div id="view_ad">광고</div>'),
            ("KBS", '<aside>추천</aside>'),
            ("KBS", '<div hidden>숨김</div>'),
            ("이데일리", '<div id="view_ad01">광고</div>'),
        ):
            with self.subTest(name=name, widget=widget):
                markup = "지난해 매출 1200" + widget + "2025년에는<br>" + BODY
                expected = "지난해 매출 1200\n2025년에는\n" + BODY.strip()
                page = (HEAD + WRAPPERS[name].format(markup)).encode()
                self.assertEqual(read_page(page, name, TITLE), (TITLE, expected))
                if name == "이데일리":
                    self.assertEqual(edaily.body_text(markup), expected)

    def test_unwrapped_images_keep_numbers_apart_without_splitting_inline_units(self):
        for image in ('<img src="photo.jpg" style="display:block">',
                      '<img src="photo.jpg">', '<span><img src="photo.jpg"></span>'):
            markup = ('지난해 매출 <strong>1200</strong>' + image
                      + '<span>2025년</span>부터 목표 <em>5만</em>2000원<br>' + BODY)
            expected = '지난해 매출 1200\n2025년부터 목표 5만2000원\n' + BODY.strip()
            for name in ('한국경제TV', '이데일리'):
                with self.subTest(name=name, image=image):
                    page = (HEAD + WRAPPERS[name].format(markup)).encode()
                    self.assertEqual(read_page(page, name, TITLE), (TITLE, expected))
                    self.assertEqual(verified_text(page, BODY[:50], name), expected)
            with self.subTest(source='이데일리 목록', image=image):
                self.assertEqual(edaily.body_text(markup), expected)

    def test_unscoped_fallback_keeps_legacy_spacing(self):
        page = b'<div id="articleText">1<p>2</p>3<aside>x</aside>4<li>5</li>6</div>'
        self.assertEqual(article_element(page, "헤럴드경제"), "12\n3456")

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
                self.assertIsNone(verified_text(page + b' "isAccessibleForFree": false', BODY[:50], name))

    def test_partial_generic_result_cannot_replace_the_lead_or_last_paragraph(self):
        lead = "첫 매출은 260만원으로 작년보다 큰 폭으로 늘었다."
        end = "마지막 예상치는 3.5%다."
        for name, wrapper in WRAPPERS.items():
            with self.subTest(name=name):
                page = (HEAD + wrapper.format(lead + "<br>" + BODY + "<br>" + end) + RAIL).encode()
                expected = f"{lead}\n{BODY.strip()}\n{end}"
                with patch("news.direct.extract", return_value=BODY) as direct, \
                        patch("news.bodies.extract", return_value=BODY) as repair:
                    self.assertEqual(read_page(page, name, TITLE), (TITLE, expected))
                    self.assertEqual(verified_text(page, BODY[:50], name), expected)
                    direct.assert_not_called()
                    repair.assert_not_called()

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
        hidden_primary = '<template>' + primary + '</template>'
        self.assertEqual(read_article((HEAD + hidden_primary + legacy).encode(), "KBS", TITLE), BODY.strip())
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
            "노컷뉴스": (
                '<span class="news-image fr-img-caption"><span class="fr-inner">사진 설명</span></span>'
                '<div><iframe>광고</iframe></div><a class="btn_lang">번역</a>'
            ),
            "한경비즈니스": (
                '<div class="util-audio-area"><div id="audioBody">음성</div></div>'
                '<figure class="article-figure"><img><figcaption>사진 설명</figcaption></figure>'
            ),
            "한국경제TV": '<img><div><a href="https://www.hankyung.com/premium9">구독하기</a></div>',
            "디지털데일리": '<div class="view_img img_center"><img><p class="caption">사진 설명</p></div>',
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

    def test_nocut_feature_keeps_intro_and_paragraphs_but_not_related_series(self):
        feature = ('<div id="pnlWrap"><div class="sec_b"><div class="con_b">'
                   '<div class="summary_l"><div>도입</div><div><ul><li><a>다른 기사</a></li></ul></div></div>'
                   '<div class="cb">첫 문단</div><div class="cb">' + BODY + '</div>'
                   '<div id="divCommonRelated">추천</div><div id="pnlJebo">제보</div></div></div></div>')
        page = (HEAD + feature).encode()
        self.assertEqual(read_article(page, "노컷뉴스", TITLE), "도입\n첫 문단\n" + BODY.strip())
        self.assertIsNone(read_article((HEAD + feature.replace("pnlWrap", "rail")).encode(), "노컷뉴스", TITLE))

    def test_recommendations_and_timestamps_cannot_pad_article(self):
        for name, html in {
            "디지털데일리": '<ul id="side_recom_news_list"><li><p class="title">다른 기사</p>'
                          '<span class="date">12:43</span></li></ul><div class="favorite_news">인기</div>',
            "노컷뉴스": '<div class="news-related_n">다른 기사</div><div id="pnlJebo">제보</div>',
        }.items():
            for content in ("가" * 141, BODY):
                with self.subTest(name=name, size=len(content)):
                    page = (HEAD + WRAPPERS[name].format(content + html * 40) + html * 40).encode()
                    expected = None if len(content) == 141 else content.strip()
                    self.assertEqual(read_article(page, name, TITLE), expected)
                    self.assertEqual(verified_text(page, content[:50], name), expected)

    def test_tables_and_inline_figures_are_not_photo_captions(self):
        table = '<table><tr><th>분기 매출</th><td>260만원</td></tr><tr><td>증감률</td><td>-2.5%</td></tr></table>'
        for name, wrapper in WRAPPERS.items():
            with self.subTest(name=name):
                html = '<div><span>요약</span></div><figure>' + table + '</figure>' + BODY
                page = (HEAD + wrapper.format(html)).encode()
                self.assertEqual(read_article(page, name, TITLE), "요약\n분기 매출 260만원\n증감률 -2.5%\n" + BODY.strip())

    def test_edaily_embedded_edition_uses_the_same_access_and_cell_rules(self):
        markup = ('<div hidden>숨김</div><table><tr><td>120</td><td>260</td></tr></table>'
                  '<div id="view_ad02">광고</div>' + BODY)
        page = (HEAD + WRAPPERS['이데일리'].format(markup)).encode()
        self.assertEqual(edaily.body_text(markup), '120 260\n' + BODY.strip())
        self.assertEqual(edaily.body_text(markup), read_article(page, '이데일리', TITLE))
        self.assertIsNone(edaily.body_text(markup + '<script>{"isAccessibleForFree":false}</script>'))
