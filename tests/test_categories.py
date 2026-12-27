import unittest
from news.classification.categories import category_for, path_label, LEGACY_GROUP
from news.classification.sections import article_section, listing_label


class CategoryTests(unittest.TestCase):
    def test_thirteen_desks(self):
        examples = {"경제":"생활경제", "증권":"증시", "산업":"반도체", "국제경제":"글로벌경제",
                    "금융":"은행", "원자재":"석유·자원", "국제정세":"국제정치",
                    "국내 정치":"국회/정당", "사회":"사회일반", "과학":"과학기술",
                    "IT":"IT·과학", "문화":"미술", "연예":"연예일반"}
        for expected, label in examples.items():
            with self.subTest(label=label):
                self.assertEqual(category_for(label), expected)
                self.assertEqual(category_for(expected), expected)

    def test_unclassified_and_excluded(self):
        for label in (None, "", LEGACY_GROUP, "스포츠", "국제스포츠", "지역", "날씨", "생활", "칼럼"):
            self.assertIsNone(category_for(label))

    def test_publisher_label_before_hint(self):
        data = '<meta property="article:section" content="국회/정당">'.encode()
        self.assertEqual(article_section("YTN","https://example.org/a",data,"정치"),"국회/정당")
        self.assertEqual(listing_label("YTN","/news/list.php?mcd=0105&page={}"),"과학")
        self.assertEqual(path_label("매일경제","https://www.mk.co.kr/news/politics/1"), "politics")
        self.assertIsNone(path_label("매일경제","https://www.mk.co.kr/news/sports/1"))

    def test_legacy_section_needs_article_identity(self):
        from news.direct import recover_section
        page = '<meta property="article:section" content="문화"><title>서울에서 열린 특별 전시회</title>'.encode()
        url = "https://example.org/article/1"
        self.assertEqual(recover_section("신문", url, "서울에서 열린 특별 전시회", "본문", page), "문화")
        self.assertIsNone(recover_section("신문", url, "서로 다른 신문의 다른 기사", "본문", page))
