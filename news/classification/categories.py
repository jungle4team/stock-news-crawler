"""Map publisher section labels to one service category without using headlines."""
import re
from urllib.parse import urlsplit

LEGACY_GROUP = "경제·증권·산업"

# More specific desks precede broad parents such as 경제 or 사회.
RULES = [(category, re.compile(pattern, re.I)) for category, pattern in (
    ("국제경제", r"(국제|세계|글로벌|해외)\s*(경제|금융|시황|증시|주식|마켓|시장)|world economy|global markets"),
    ("원자재", r"원자재|원유|국제유가|^유가$|에너지|^자원$|광물|금속|천연가스|석유|가스시장|LNG|LPG|곡물|농산물|금시세|금값|국제상품|석탄|금시장|^(commodit(y|ies)|energy|metals)$"),
    ("국제정세", r"외교|국제(정세|정치|일반|분쟁|관계|사회)|세계일반|지정학|^(국제|세계|글로벌|해외)(?:$|[ ,./·ㆍ>])|^(world|inter|international|global|geopolitics|diplomacy|외신|안보)$"),
    ("증권", r"증권|증시|주식|주가|코스피|코스닥|종목|시황|자본시장|투자|^(마켓|stock|markets?)$"),
    ("금융", r"금리|통화정책|중앙은행|환율|자금시장|카드사|금융|은행|보험|재테크|채권|외환|핀테크|^(finance|financial|forex|banking|financial markets)$"),
    ("국내 정치", r"^(국내\s*)?정치|국회|대통령|정당|선거|청와대|여의도정치|^(politics|political|ptoday)$"),
    ("연예", r"연예|엔터테인먼트|가요|방송연예|아이돌|드라마|케이팝|K-?POP|^(entertain(ment)?|star|stars|showbiz)$"),
    ("과학", r"^(과학|우주|천문)|기초과학|과학기술|^(science|research)$"),
    ("IT", r"(?<![a-z])it(?![a-z])|정보통신|정보기술|인터넷|소프트웨어|모바일|인공지능|사이버보안|테크놀로지|게임산업|^(tech|technology|digital|ai|테크|통신|보안|게임)$"),
    ("사회", r"^사회|사건|사고|노동|교육|법조|복지|검찰|경찰|법원|^(society|social)$"),
    ("경제", r"경제|부동산|통상|^(재정|economy|economics|real_?estate|policy)$"),
    ("산업", r"산업|기업|재계|중기벤처|스타트업|유통|반도체|배터리|자동차|조선업|철강|건설|제약|바이오|^(중기|벤처|business|industry)$"),
    ("문화", r"^문화|생활·문화|예술|문학|출판|공연|전시|미술|영화|뮤지컬|문화재|^(culture|arts?|books?|movie|music)$"),
)]
EXCLUDED = re.compile(r'스포츠|야구|축구|골프|농구|배구|날씨|사설|칼럼|오피니언|^지역|^(sports?|opinion|weather|local)$', re.I)


def category_for(label):
    if not label or label == LEGACY_GROUP or EXCLUDED.search(label):
        return None
    for category, pattern in RULES:
        if pattern.search(label.strip()):
            return category
    return None


def path_label(publisher, url):
    parts = urlsplit(url).path.strip("/").split("/")
    if publisher in {"매일경제", "서울신문", "동아일보", "더팩트"}:
        if len(parts) < 2 or parts[0] not in {"news", "read"}:
            return None
        label = parts[1]
    elif publisher in {"뉴스1","머니투데이","조선비즈","조선일보"}:
        label = parts[0]
    else:
        return None
    return label if category_for(label) else None


def backfill(db):
    rows = db.execute("""SELECT a.id,a.publisher,a.content_url,a.raw_data->>'section',
                q.listing_section FROM news.news_articles a
                LEFT JOIN news.publisher_queue q ON q.url=a.content_url
                WHERE a.category IS NULL AND a.original_category IS NULL""").fetchall()
    updates = []
    for article_id, publisher, url, section, hint in rows:
        label = section if section and section != LEGACY_GROUP else hint or path_label(publisher, url or "")
        if label and label != LEGACY_GROUP:
            updates.append((label, category_for(label), article_id))
    with db.transaction(), db.cursor() as cur:
        cur.executemany("""UPDATE news.news_articles SET original_category=%s,category=%s
                         WHERE id=%s AND original_category IS NULL AND category IS NULL""", updates)
        return cur.rowcount
