# stock-news-crawler

언론사 공개 사이트맵, RSS, 기사 목록에서 경제·증권·산업·국제경제·금융·원자재·국제정세·국내 정치·사회·과학·IT·문화·연예 뉴스를 수집한다. 네이버 자동 수집과 후보 연결은 중단했다. 기존 기사와 종목 후보는 PostgreSQL에 보존하며, 본문이 비어 있는 기사만 해당 언론사에서 보충한다.

## 폴더 구조

아래 명령은 모두 저장소 루트에서 실행한다. 로컬 환경과 데이터 폴더는 내부 파일을 생략했다.

```text
stock-news-crawler/
├── crawler.py                # 실시간 기사 수집, 대기열 처리, 본문 보충 실행
├── categories.py             # 기존 기사의 빈 카테고리 채우기
├── history.py                # 과거 기사 수집 초기화 또는 재개
├── launch_agents.py          # macOS에 5분 간격 자동 수집 작업 등록
├── run_history.py            # macOS에서 과거 수집 작업을 백그라운드로 시작
├── schema.sql                # 기사 테이블, 수집 대기열, 조회용 뷰 정의
├── history.sql               # 과거 수집 진행 상황을 저장할 테이블 정의
├── news/                     # 기사 수집과 분류 로직
│   ├── __init__.py           # news 패키지 표시
│   ├── database.py           # PostgreSQL 연결과 서울 시간대 설정
│   ├── direct.py             # 새 기사 URL 발견, 대기열 처리, 원문 저장
│   ├── bodies.py             # 기사 원문 대조, 본문 추출과 검증
│   ├── history.py            # 기간별 과거 기사 수집과 진행 상황 저장
│   ├── candidates.py         # 기존 네이버 후보와 기사 연결 (현재 미사용)
│   ├── classification/       # 기사 분류
│   │   ├── __init__.py       # 분류 패키지 표시
│   │   ├── sections.py       # 언론사 목록과 원문에서 섹션 정보 추출
│   │   └── categories.py     # 언론사별 섹션을 공통 카테고리로 변환
│   └── sources/              # 언론사별 기사 목록 조회
│       ├── __init__.py       # 수집처 패키지 표시
│       ├── archive.py        # 아카이브에서 날짜와 기사 제목 추출
│       ├── dated.py          # 날짜별 기사 목록을 페이지 단위로 조회
│       ├── edaily.py         # 이데일리의 날짜별 섹션 목록 조회
│       └── press_search.py   # 언론사 검색으로 누락된 기사 찾기
├── tests/                    # 네트워크 없이 실행하는 단위 테스트
│   ├── __init__.py           # unittest가 테스트 패키지를 찾도록 표시
│   ├── test_bodies.py        # 본문 추출과 원문 대조 검증
│   ├── test_categories.py    # 섹션과 카테고리 분류 규칙 검증
│   ├── test_direct.py        # 기사 수집과 대기열 처리 검증
│   ├── test_history.py       # 과거 기사 수집 범위와 메타데이터 검증
│   ├── test_outlets.py       # 언론사별 피드와 목록 처리 검증
│   └── test_schedule.py      # 자동 수집 작업 등록 대상 검증
├── data/                     # 로컬 실행 로그, DB 백업, 작업용 스크립트
├── .venv/                    # 프로젝트 전용 파이썬 가상환경
├── requirements.txt          # 설치할 파이썬 라이브러리 목록
├── .gitignore                # Git에서 제외할 로컬 파일과 폴더 목록
└── README.md                 # 설치, 실행, 운영 방법
```

## 설치와 실행

Python 3.11 이상과 PostgreSQL을 사용한다. 기본 접속 주소는 `postgresql://localhost:5432/stock`이다. 기존 DB에도 `schema.sql`을 한 번 적용해야 수집 대기열과 후보 테이블, 본문 조회 뷰가 추가된다. 다른 DB를 쓸 경우 `NEWS_DATABASE_URL`을 설정한다.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
psql -X -1 -v ON_ERROR_STOP=1 "${NEWS_DATABASE_URL:-postgresql://localhost:5432/stock}" -f schema.sql
.venv/bin/python categories.py
.venv/bin/python crawler.py
```

- `--drain`은 언론사 목록을 새로 요청하지 않고 대기 중인 URL만 언론사당 최대 100건씩 처리한다.
- `--retry-urls --publisher 한경비즈니스`는 원문 주소가 있으나 검증이나 요청에 실패한 기존 기사만 다시 검사한다. 언론사를 생략하면 본문 추출 규칙을 등록한 언론사들을 대상으로 한다.
- `--bodies-only`는 종목과 기사 목록 수집을 생략하고 본문이 없는 기존 기사를 다시 처리한다.
- `--bodies-only --publisher 뉴스1`로 한 언론사만 다시 처리할 수 있다.
- 기본 실행과 `--pending-only`는 언론사 목록을 조회하고 본문 대기열을 처리한다.
- `.venv/bin/python -m unittest -v`로 네트워크 없이 검증 규칙을 테스트한다.

## 저장과 검증

### 신규 기사

- 등록한 59개 언론사에서 최근 24시간의 공개 기사 목록을 조회한다. 기사 제목이나 시가총액으로 대상을 제한하지 않는다. `news/classification/sections.py`에서 섹션 전용 목록, 섹션 URL, 원문 카테고리 메타데이터와 탐색 경로를 사용한다. 금융·부동산·기업과 산업별 하위 분야를 포함한다. 국제경제·국제금융 외에 국제·세계·외교 목록을 포함하므로 해외 일반 뉴스도 섞일 수 있다. 원자재에는 석유·천연가스·금속·곡물과 에너지·자원 섹션을 포함한다. 포털 노출 여부는 사용하지 않는다.
- 여러 분야가 섞인 사이트맵은 원문을 확인해야 분야를 알 수 있다. 이때 다른 분야의 제목과 URL도 `news.publisher_queue`에 들어간다. 요청 범위에 해당하는 섹션이 확인되지 않으면 `no_section_match`로 남기고 기사 본문 테이블에는 저장하지 않는다.
- URL로 중복을 막는다. 5분마다 언론사당 최대 40건을 처리하고 나머지는 대기열에 보관한다. 요청 및 검증 실패 시 30분 간격으로 최대 3회 시도한다. 기사 제목은 원문 일치 여부 확인에 사용한다. 언론사의 공개 목록 범위, 섹션 표시 누락, 접근 제한, 유료 기사, 짧은 기사, 요청 실패 등으로 누락될 수 있다.
- 본문을 확인한 기사만 `news.news_articles`에 `source='PUBLISHER'`로 저장한다. 원문 URL은 `external_id`, `url`, `content_url`에 저장한다. `raw_data.section`에는 확인한 섹션명이나 섹션 경로를 기록한다. 전용 목록에서 확인한 섹션은 대기열의 listing_section에 보존해 원문을 늦게 처리해도 사용할 수 있다. 기존 경제·증권·산업 전용 목록에서 세부 분야를 확인할 수 없으면 경제·증권·산업으로 기록한다. 이 값은 언론사 분류에 기반하므로 개별 기사의 실제 주제와 다를 수 있다. 기존 기사와 일치하면 기존 행의 본문을 채우고 원래 ID와 출처를 유지한다.
- `news.articles_with_content`는 같은 원문 URL이 여러 행에 존재하면 먼저 저장된 기사 ID 한 건만 보여준다. 원본 행과 기존 후보 연결은 유지한다.

### 카테고리 조회

`news.news_articles`와 `news.articles_with_content` 모두 다음 컬럼을 제공한다.

- `original_category`에 언론사 원문에서 확인한 섹션명을 저장한다. 필요한 경우 전용 목록명이나 원문 URL의 섹션 코드를 사용한다.
- `category`에는 `news/classification/categories.py`의 규칙에 따라 13개 분야 중 대표 분야 하나를 저장한다. 예를 들어 국회/정당은 국내 정치로, 사회일반은 사회로 분류한다. 혼합 섹션에서는 실제 기사 주제와 다를 수 있다. IT·과학은 IT로, 문화·연예는 연예로 처리한다.
- 기존 원본 JSON과 기사 ID는 보존한다. 이전 수집기의 공통 표시인 경제·증권·산업만 있고 분야를 특정할 근거가 없으면 컬럼은 NULL로 남는다.

기존 DB에 `schema.sql`을 적용한 뒤 `categories.py`를 실행하면 저장된 메타데이터와 URL로 비어 있는 카테고리를 채운다. 5분 자동 수집 시에는 새 기사 처리 후 미분류 원문을 언론사당 최대 4건씩 대조한다. 본문이나 제목을 대조해 같은 기사임을 확인할 때만 분류를 채운다. `category_checked_at`에 이 보충 작업의 시도 시각을 기록하고 실패한 기사도 자동 반복하지 않는다.

```sql
SELECT category, count(*)
FROM news.articles_with_content
GROUP BY category ORDER BY count(*) DESC;
```

### 기존 종목 후보

KIS 회사명 조회와 신규 종목 연결은 실행하지 않는다. `news.collection_targets`, `news.naver_candidates`, `news.news_article_stocks`는 이전 수집 이력으로 유지한다.

### 기존 데이터 보충

이전 방식으로 수집한 `source='NAVER'` 기사 ID와 요약, URL, 원본 JSON은 유지한다. `--bodies-only` 실행 시 언론사·한국 발행일·제목으로 조회하고, 제목이 바뀐 경우에는 유사한 후보도 찾는다. 매일경제와 한국경제는 목록에 없는 기사를 언론사 검색에서 제목 일부로 다시 찾는다. 발행일과 제목 유사도를 확인한 뒤 원문을 검증한다. 머니투데이는 일별 사이트맵을, 연합뉴스TV 등은 날짜별 지면 또는 섹션 목록을 이용한다. 복수 후보는 분 단위 시각으로 대조한다. 요약과 연속 32자가 일치하고 정규화 후 150자 이상이면서 요약보다 30자 이상 긴 본문만 저장한다. 완료된 본문을 덮어쓰지 않는다.

| content_status | 의미 |
| --- | --- |
| pending | 본문 수집 대기 |
| saved | 본문 저장 완료 |
| unsupported | 해당 언론사 수집 경로 미등록 |
| no_match | 조회한 목록에서 제목과 날짜가 일치하는 후보를 찾지 못함 |
| ambiguous | 여러 원문 후보가 남음 |
| feed_error | 언론사 기사 목록을 읽지 못함 |
| blocked | 요청 경로 제한 또는 해당 사이트 요청 중단 |
| request_error | 상세 페이지 요청 또는 처리 오류 |
| unverified | 본문 추출 또는 요약 대조 기준 미충족 |

기사 목록에 과거 자료가 없거나 제목이 바뀌면 누락될 수 있다. 본문 미확보 시 `content`는 NULL로 유지한다. 수집 여부와 별개로 재배포, AI 학습 및 검색 활용은 언론사별 이용 조건을 확인해야 한다. 이 수집기는 모델 학습을 수행하지 않는다.

## 수집 현황 조회

```sql
SELECT count(*) FROM news.articles_with_content;
SELECT status, count(*) FROM news.publisher_queue GROUP BY status;
SELECT source, content_status, count(*) AS articles
FROM news.news_articles
GROUP BY source, content_status ORDER BY articles DESC;

SELECT publisher, count(content) AS saved, count(*) AS total
FROM news.news_articles
GROUP BY publisher ORDER BY saved DESC;
```

## macOS에서 5분마다 신규 기사 수집

로그인한 사용자 계정의 LaunchAgent `kr.jay.stock-news.body`만 사용한다. Mac이 깨어 있고 네트워크와 PostgreSQL이 연결돼 있어야 한다. 매시 02, 07, 12, …, 57분에 언론사 목록을 조회한다. 잠자기 중에는 실행이 지연되고 놓친 여러 실행은 하나로 합쳐질 수 있다. PostgreSQL 세션 잠금이 중복 실행을 막는다.

기본 로컬 DB를 사용하는 Mac에서 최초 등록 시 가상환경을 만든 저장소 루트에서 `.venv/bin/python launch_agents.py`를 한 번 실행한다. 기존 `kr.jay.stock-news.list`는 비활성 상태로 유지한다.

```sh
launchctl print "gui/$(id -u)/kr.jay.stock-news.body"
tail -f data/body.log
```

자동 실행을 중지하려면 아래 명령을 사용한다.

```sh
launchctl disable "gui/$(id -u)/kr.jay.stock-news.body"
launchctl bootout "gui/$(id -u)/kr.jay.stock-news.body"
```

다시 시작할 때는 본문 작업만 등록한다.

```sh
launchctl enable "gui/$(id -u)/kr.jay.stock-news.body"
launchctl bootstrap "gui/$(id -u)" "$HOME/Library/LaunchAgents/kr.jay.stock-news.body.plist"
```

## 최근 3개월 과거 기사 수집

실시간 수집과 별도로 한 번 실행한다. 초기화할 때 PostgreSQL의 현재 시각과 3개월 전 시각을 고정한다. 미완료 작업이 있으면 같은 기간과 진행 기록을 사용한다.

```sh
.venv/bin/python history.py --init
.venv/bin/python run_history.py
tail -f data/history.log
```

macOS 로그인 세션의 `kr.jay.stock-news.history` 작업으로 실행된다. 실시간 작업이 잠금을 보유하면 과거 수집은 다음 요청 전에 대기한다. 잠자기 중에는 진행되지 않는다. 로그아웃이나 재부팅 후에는 PostgreSQL을 켜고 `run_history.py`를 다시 실행한다. 이미 등록된 작업이 종료된 경우 `launchctl kickstart "gui/$(id -u)/kr.jay.stock-news.history"`로 재개한다. 터미널에서 직접 재개하려면 `.venv/bin/python history.py`를 사용한다.

```sql
SELECT * FROM news.history_runs ORDER BY id DESC;
SELECT publisher, saved, first_saved, last_saved, waiting, existing, failures,
       lists_left, limited_lists
FROM news.history_status
WHERE run_id = (SELECT max(id) FROM news.history_runs)
ORDER BY saved DESC;
```

- `news.crawl_progress`는 언론사별 목록과 다음 페이지를, `news.history_queue`는 발견된 URL과 처리 결과를 저장한다. 목록을 더 읽으면 대기 건수도 늘어날 수 있다.
- `saved`는 본문을 확보해 새로 저장한 건수다. 기존 기사는 유지한다. `news.news_articles.collection_mode`는 과거 수집 시 BACKFILL, 변경 이후 기본값은 REALTIME이고 변경 전 행은 NULL이다.
- 언론사별 공개 목록, 사이트맵, 피드의 제공 기간이 다르다. `limited_lists`에는 최근 기사만 있는 피드나 반복되는 목록 등도 포함된다. 종료 시각은 대기열 처리가 끝난 시각이며 해당 기간의 전수 확보를 보장하지 않는다.

## 거시경제 지표 8종의 과거 10년 수집

뉴스 작업과 별도로 실행한다. 발급받을 API 키는 없다. 기존 `NEWS_DATABASE_URL` 설정을 사용하며 기본 저장 위치는 로컬 `stock` DB의 `macro` 스키마다.

```sh
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m macro --as-of 2026-12-28
```

`--as-of`는 조회 기간의 끝 경계로, 해당 일자는 제외한다. 생략하면 한국 시간 오늘을 사용한다. 위 실행의 일별 범위는 2016-12-28부터 2026-12-27까지이며 월별 범위는 2016-12부터 2026-11까지다. 입력한 날짜 시점의 초판 통계만을 복원하는 기능은 없다. 최신 월 자료가 아직 나오지 않았거나 출처의 형식이 바뀌어 검증에 실패하면 전체 저장을 중단한다.

| 지표 코드 | 값과 단위 | 공식 출처 |
|---|---|---|
| KR_BASE_RATE | 한국 기준금리, % | [한국은행](https://www.bok.or.kr/portal/singl/baseRate/list.do?dataSeCd=01&menuNo=200643) |
| US_POLICY_RATE | 미국 연방기금 목표금리 범위, % — 하한은 actual_value, 상한은 upper_value | [연준 공개시장운영](https://www.federalreserve.gov/monetarypolicy/openmarket.htm) |
| USD_KRW | 미 달러당 원화, 뉴욕 정오 매입률 | [연준 H.10](https://www.federalreserve.gov/releases/h10/hist/dat00_ko.htm) |
| US_TREASURY_10Y | 미국 10년물 국채 파수익률, % | [미국 재무부 XML](https://home.treasury.gov/treasury-daily-interest-rate-xml-feed) |
| US_CPI | 미국 도시 소비자물가지수, 계절조정 전 지수 수준(1982~84년 평균 100) | [BLS CUUR0000SA0](https://data.bls.gov/timeseries/CUUR0000SA0) |
| US_UNEMPLOYMENT | 미국 실업률, 계절조정, % | [BLS LNS14000000](https://data.bls.gov/timeseries/LNS14000000) |
| WTI_SPOT | 쿠싱 WTI 현물, 미 달러/배럴 | [EIA](https://www.eia.gov/dnav/pet/hist/rwtcd.htm) |
| KR_CHIP_EXPORTS | 한국 반도체 월별 수출, 백만 미 달러 | [산업통상부 수출입 동향](https://www.motir.go.kr/kor/article/ATCL3f49a5a8c?searchCondition=1&searchKeyword=수출입%20동향) 품목별 수출 추이 부록 |

- `macro.economic_indicators`의 기본 키는 `(indicator_code, reference_date)`다. 변경된 기존 값은 `macro.indicator_revisions`에 보관한다. 이력은 첫 수집 이후에 확인한 변경분만 포함한다.
- `reference_date`는 관측일 또는 해당 월의 1일이다. 한·미 기준금리는 변경일(`effective_from`) 이후 매일 적용되는 값으로 저장한다. 환율·국채·유가는 관측값이 있는 날만 저장한다.
- `report_date`는 반도체 수출 통계에 사용한 보고서 등록일이다. 연도별로 13개월 표를 사용하며 겹치는 월은 더 최근 보고서의 값을 우선한다. 원문과 해당 페이지는 `source_url`에서 확인한다. 발표 당시 이용 가능했던 값과 다를 수 있으므로 백테스트에 사용할 때는 최초 공표 시점과 당시 수치를 별도로 검증한다.
- 미국의 2025년 10월 [소비자물가](https://www.bls.gov/cpi/additional-resources/2025-federal-government-shutdown-impact-cpi-faq.htm)와 [실업률](https://www.bls.gov/cps/methods/2025-federal-government-shutdown-impact-cps.htm)은 미공표로 `status = 'unavailable'`, `actual_value IS NULL`이다.
- BLS API 자료의 조회일은 `collected_at`에 기록한다. [BLS 이용 조건](https://www.bls.gov/developers/termsOfService.htm)에 따른 고지문은 다음과 같다. “BLS.gov cannot vouch for the data or analyses derived from these data after the data have been retrieved from BLS.gov.”

```sql
SELECT indicator_code, min(reference_date), max(reference_date),
       count(actual_value) AS values_present, count(*) - count(actual_value) AS missing
FROM macro.economic_indicators
GROUP BY indicator_code ORDER BY indicator_code;
```

### 거시경제 지표 8종 매일 자동 수집

기존 8종의 초기 적재가 끝난 DB에서 사용한다. macOS의 로그인 사용자 전용 LaunchAgent가 매일 **09:00, 13:00**에 Python의 `macro.incremental`을 한 번씩 실행한다. 시각은 Mac 시스템 시간대 기준이며 현재 설정은 한국 시간이다. Mac이 잠들어 있으면 실행이 늦어질 수 있다. 로그아웃 중에는 실행되지 않는다. 다음 실행 때 각 지표의 마지막 저장일 이후부터 다시 확인한다. 실행할 때 PostgreSQL에 연결할 수 있어야 한다.

```sh
# 최초 등록 또는 소스·발표 기록 변경 후 실행본 갱신
.venv/bin/python -m macro.schedule

# 예약 상태와 최근 결과 확인
launchctl print "gui/$(id -u)/kr.jay.stock-news.macro"
tail -n 24 "$HOME/Library/Logs/kr.jay.stock-news.macro.log"

# 일정을 바꾸지 않고 등록된 수집기를 한 번 실행
launchctl kickstart "gui/$(id -u)/kr.jay.stock-news.macro"
```

- 실행본과 가상환경은 `~/Library/Application Support/kr.jay.stock-news.macro/`에 둔다. 설치 시 프로젝트의 `.env`와 수집 데이터는 복사하지 않는다. 예약 실행의 기본 DB는 로컬 `stock`이다. 개발 중인 소스는 `.venv/bin/python -m macro.incremental`로 한 번 실행할 수 있다.
- 지표별 마지막 날짜 이후에 공개된 값만 `macro.economic_indicators`에 추가한다. 기존 행과 수정 이력은 건드리지 않는다. 한 출처에서 오류가 나면 로그에 남기고 다른 지표는 계속 수집한다. 동시에 두 번 시작하면 PostgreSQL 잠금을 먼저 얻은 작업만 진행한다.
- 한·미 금리 변경은 적용일과 금리가 확인되면 반영한다. 변경이 없는 날의 일별 금리는 다음 날 채워 오전 수집이 당일 오후 결정을 가리지 않게 한다.
- 원·달러 환율은 기존 연준 H.10 일별 시계열을 유지한다. 환율과 WTI는 원문 끝의 최근 구간을 확인하고, 미국 국채 금리는 필요한 월만 요청한다. 휴장일과 미발표일은 값을 만들어 넣지 않는다.
- 미국 CPI·실업률과 한국 반도체 수출은 아직 저장하지 않은 대상 월이 있을 때만 확인한다. 새 발표가 없으면 이후 실행 때 다시 확인한다. 날짜별 요청을 지원하지 않는 원문은 최근 구간에 기존 값이 포함될 수 있다.

### 거시경제 지표의 발표 시각

`released_at`은 해당 기간의 통계나 적용 금리를 발표한 공식 자료의 공개 시각이다. PostgreSQL의 `timestamptz`로 저장하고 이 프로젝트에서는 한국 시간으로 조회한다. 최초 속보 시각, 서버에 도착한 시각, 나중에 수정된 수치가 공개된 시각은 따로 추적하지 않는다.

이미 수집한 데이터에 시각만 채우려면 다음 명령을 실행한다.

```sh
.venv/bin/python -m macro.releases
```

- [공식 발표 기록](macro/release_events.csv)에 발표별 근거 URL과 현지 시각, UTC 오프셋을 보관한다. `event_key`는 금리의 경우 `effective_from`, 월별 자료는 `reference_date`와 대응한다. 같은 결정이 적용되는 날은 같은 발표 시각을 가진다. 금리 동결 발표는 별도 행으로 만들지 않는다.
- 한국은 [한국은행 통화정책방향 RSS](https://www.bok.or.kr/portal/bbs/P0000559/news.rss?menuNo=200690&searchCnd=1&searchWrd=통화정책방향)의 `pubDate`와 [2020년 3월 긴급 인하 자료](https://www.bok.or.kr/portal/bbs/P0000559/news.rss?menuNo=200690&searchCnd=1&searchWrd=기준금리)를 사용한다. 미국은 [연준 발표 목록](https://www.federalreserve.gov/json/ne-press.json)과 FOMC 성명의 공개 시각을 대조했다.
- 미국 [소비자물가](https://www.bls.gov/bls/news-release/cpi.htm)와 [고용 보고서](https://www.bls.gov/bls/news-release/empsit.htm)는 각 발표문에 명시된 엠바고 해제 시각, 한국 반도체 수출은 해당 월 수출입 동향 PDF 첫 면의 보도 시각을 쓴다. 2025년 9월 미국 실업률은 발표가 지연돼 [11월 20일 발표문](https://www.bls.gov/news.release/archives/empsit_11202025.htm)에 수록됐다.
- [환율](https://www.federalreserve.gov/feeds/h10.html)·[10년물 국채 수익률](https://home.treasury.gov/policy-issues/financing-the-government/interest-rate-statistics/treasury-yield-curve-methodology/)·[WTI 현물](https://www.eia.gov/dnav/pet/hist/rwtcd.htm)은 관측값별 공개 시각을 확인하지 못해 `NULL`이다. 관측 시각이나 통상 공개 일정으로 대체하지 않는다. `status = 'unavailable'`인 행도 `NULL`이다.
- CSV는 2016년 12월부터 2026년 11월까지의 월별 자료와 2026년 12월 27일까지 적용된 금리 변경을 포함한다. 신규 수집기는 금리 변경 공지, BLS 발표문, 산업통상부 PDF에서 공식 공개 시각을 확인할 수 있을 때만 기록한다. 시각이 불명확한 경우 `NULL`로 남긴다. 이후 원문을 확인해 CSV에 추가하고 `python -m macro.releases`를 실행하면 수집 시각과 수정 이력을 유지하며 빈 발표 시각만 보완한다.
- 백테스트에서 당시 알려진 값이 필요하면 초판 발표치와 정정 이력을 별도로 확인해야 한다. 예컨대 2023년 4월 반도체 수출의 공개 시각은 5월 1일 오전 10시지만 현재 값은 12월 1일 등록된 통계표에서 가져왔다.

```sql
SELECT indicator_code, count(*) AS total, count(released_at) AS timed,
       count(DISTINCT released_at) AS releases,
       count(*) FILTER (WHERE status = 'unavailable') AS unpublished
FROM macro.economic_indicators
GROUP BY indicator_code ORDER BY indicator_code;
```
