# stock-news-crawler

국내 언론사 58곳의 뉴스, 거시경제 지표 8종, OpenDART 공시를 수집한다. 세 수집기는 같은 PostgreSQL 데이터베이스에서 각각 독립적으로 실행된다. 공시 원문 ZIP은 기본 로컬 파일 또는 [비공개 S3](docs/dart-storage.md)에 보관한다.

| 작업 | 실행 방법 | 저장 위치 | macOS 예약 |
| --- | --- | --- | --- |
| [신규 기사](#실시간-수집-옵션) | `crawler.py` 또는 `crawler.py --watch 한국경제` | `news.news_articles` | 등록 시 5분 간격 |
| [과거 기사](#최근-3개월-과거-기사-수집) | `history.py --init`으로 초기화 후 `history.py` | `news.news_articles` | 수동 시작 |
| [거시경제 지표](#거시경제-지표-8종의-과거-10년-수집) | `-m macro`로 초기 적재 후 `-m macro.incremental` | `macro.economic_indicators` | 등록 시 매일 09:00, 13:00 |
| [당일 공시](docs/dart-intraday.md) | `-m disclosure.intraday` | 당일 목록과 검증한 ZIP | 별도 상시 실행, 기본 5분 대기 |
| [공시 목록](#opendart-과거-1년-공시-목록) | `-m disclosure --as-of 2026-12-28` | `disclosure.filings` | 매일 01:10 전날까지 증분 수집 |
| [공시 원문](#opendart-공시-원문-zip) | `-m disclosure.documents --as-of 2026-12-28` | `disclosure.documents`, `data/dart/` | 등록 시 매일 01:10 목록 수집 후 실행 |

표의 실행 명령 앞에 `.venv/bin/python`을 붙인다. [설치와 실행](#설치와-실행) 후 필요한 작업만 선택한다. 예약 시각은 Mac의 시간대가 한국으로 설정된 경우를 기준으로 한다.

## 데이터 수집 모니터

- 상단에 뉴스 작업 중단·로그 15분 정체, 공시 및 지표의 예약 시각 30분 경과 후 미실행, 수집 오류를 표시한다. 브라우저 알림은 사용자 허용 후 탭이 열려 있고 자동 갱신이 켜져 있을 때 작동한다. 백그라운드 탭에서는 브라우저가 갱신을 지연할 수 있다.
- 과거 뉴스의 현재 대기 URL 수를 최근 1시간 과거 저장량으로 나누어 예상 시각을 표시한다. 공시는 최근 7일 중 어제까지 처리한 날의 평균 완료 건수와 일일 상한 중 작은 값으로 계산한다. 기록이 없으면 최근 24시간 저장량을 쓴다. 새로 발견할 자료는 제외한다.
- 과거 수집은 성공한 robots.txt 규칙을 10분간 재사용한다. 조회가 실패하면 해당 매체의 다음 시도만 늦추며 목록과 본문의 시도 횟수는 유지한다. 네트워크 장애는 1~16분, 그 외는 30분 이상 기다리며 Retry-After를 반영한다.

상단에서 뉴스, 공시, 거시경제지표를 전환한다. 공시는 전체 DART 목록과 원문 저장 기록을 분리한다. 남은 건수는 미처리와 재시도의 합이며 디스크 파일을 다시 검사하지 않는다. 거시경제지표는 지표별 최신 기준일과 저장 시각, 예약 로그의 마지막 실행 결과를 표시한다. 수동 실행이나 로그가 없는 경우에는 예약 실행 결과와 DB 상태가 다를 수 있다.

기존 뉴스 및 과거 수집 스키마가 설치된 DB에서 사용한다. 저장소 루트에서 `.venv/bin/python monitor.py`를 실행하고 [로컬 대시보드](http://127.0.0.1:8765/)를 연다. 포트가 이미 사용 중이면 기존 대시보드를 먼저 확인한다. 서버는 로컬에만 바인딩하며 수집기와 독립적으로 실행된다. 로그인 시 자동 등록은 하지 않는다.

- `monitor.py`가 PostgreSQL 읽기 전용 트랜잭션과 수집 로그 수정 시각으로 상태를 집계한다. `monitor.html`은 창이 보이거나 브라우저 알림이 허용되면 30초마다 `GET /api/status`를 조회한다. 스냅샷 캐시는 15초다.
- 저장량은 수집 시각 기준이다. 전체 건수는 과거 수집 모드가 없는 자료를 포함한다. 그래프는 현재 진행 중인 구간을 포함해 5분·15분·1시간 단위로 표시한다.
- DB 잠금을 실제 보유한 프로세스만 실행으로 본다. 실시간 작업 중에는 과거 작업이 양보한다. 로그 지연 15분은 점검 기준이다. 등록 상태나 장애 원인을 확정하는 신호는 아니다.
- 실시간 URL 대기는 본문이 연결되지 않고 next_try가 있는 항목이다. 과거 큐는 현재 실행 또는 최근 완료 실행을 집계한다. 오류·차단은 재시도 대기가 끝난 누적 건수이며 최근 실패율과 다르다. 본문 검수 후보는 자동 삭제하지 않는다.
- 현재 로그인 세션에서 launchctl로 시작한 경우 중지는 `launchctl bootout "gui/$(id -u)/kr.jay.stock-news.monitor"`로 한다. 이 명령은 뉴스 수집기를 중단하지 않는다.
- 기본 테스트는 `.venv/bin/python -m unittest tests.test_monitor`로 실행한다. 대시보드와 Chrome, Playwright가 준비된 개발 환경에서는 `TEST_MONITOR=1 .venv/bin/python -m unittest tests.test_monitor`로 실제 화면까지 검사한다.

### 큐 계측과 로컬 장애 시험

기존 DB는 수집기 업데이트 전에 `schema.sql`, `history.sql` 순으로 적용한다. 기존 항목의 최초 등록 시각은 추측해서 채우지 않는다. 등록 시각이 없으면 재시도 예정 시각부터 지난 시간을 최장 대기의 하한으로 사용한다.

- 최근 1시간의 완료 URL은 최종 결과가 기록된 큐 행으로 계산한다. 재시도 대기 중인 URL은 제외한다. 신규 저장과 기존 본문 재사용 중 재사용한 비율이 중복률이다. 기사 내용의 유사도와는 별개다.
- 신규 저장 중 등록 시각이 있는 건의 등록부터 저장까지 p95를 표시한다. 실시간은 발행부터 등록까지도 측정한다. 언론사 HTTP p50·p95·p99는 경로·매체별 요청을 시간순이 아닌 소요 시간순으로 정렬한 뒤 해당 백분위 순번을 올림해 구한다. 요청 간 대기는 제외하고 통신 실패와 시간 초과를 포함한다.
- macOS에서 `initdb`, `pg_ctl`이 PATH에 있으면 아래 명령으로 별도 PostgreSQL을 생성해 테스트한다. 임시 디렉터리의 유닉스 소켓만 사용한다. 테스트 후 임시 DB는 정리된다.

```sh
TEST_RECOVERY=1 .venv/bin/python -m unittest -v tests.test_recovery_local
```

테스트는 기사 입력과 파서를 고정하고 실제 저장 트랜잭션을 사용한다. 커밋 전 자식 프로세스 강제 종료, 임시 DB 중단·재기동, 중복 전달, 언론사 429 모의 응답, 12개 스레드의 1,000건 처리를 검증한다. 입력 URL과 저장된 외부 ID, 완료 큐를 대조한다. 장애 후 재실행과 재시도 시각 변경은 테스트가 수행한다. 운영 워커의 자동 재시작이나 외부 서비스 성능을 검증하는 시험은 아니다.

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
│   ├── watch.py              # 매체별 수집 주기와 조건부 피드 요청
│   ├── render.py             # 본문이 비어 있는 조선일보 기사만 Crawl4AI로 재검증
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
├── macro/                    # 거시경제 지표 8종
│   ├── __main__.py           # 과거 10년 초기 적재
│   ├── sources.py, http.py   # 지표별 원천 데이터 조회
│   ├── incremental.py        # 마지막 저장일 이후 증분 수집
│   ├── releases.py, publication.py, release_events.csv  # 발표 시각 관리
│   ├── schedule.py           # macOS 자동 수집 등록
│   └── schema.sql            # 지표 테이블 정의
├── disclosure/               # OpenDART 공시
│   ├── __main__.py           # 날짜별 목록 조회와 건수 검증
│   ├── schema.sql            # 공시 목록과 완료 날짜
│   ├── documents.py          # 원본 ZIP 다운로드와 무결성 검증
│   ├── documents.sql         # 원문 경로, 해시, 처리 상태
│   └── daily.py              # 고정된 1년치 원문 자동 재개
├── tests/                    # 뉴스, 지표, 공시 수집과 예약 실행 테스트
├── data/                     # 원문 ZIP, 실행 로그, DB 백업 등 로컬 파일
├── .venv/                    # 프로젝트 전용 파이썬 가상환경
├── requirements.txt          # 설치할 파이썬 라이브러리 목록
├── requirements-browser.txt  # 선택 설치하는 Crawl4AI 포함
├── .gitignore                # Git에서 제외할 로컬 파일과 폴더 목록
└── README.md                 # 설치, 실행, 운영 방법
```

## 설치와 실행

Python 3.11 이상과 PostgreSQL을 사용한다. 기본 접속 주소는 `postgresql://localhost:5432/stock`이다. 다른 DB를 쓸 경우 실행 환경에 `NEWS_DATABASE_URL`을 설정한다. DB 자체는 먼저 생성해야 한다. 공시 ZIP 수집 전에도 루트의 `schema.sql`을 먼저 적용한다. 거시경제 지표는 초기 적재 시 필요한 스키마를 직접 생성한다.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
```

뉴스 수집은 기존 DB에도 최신 `schema.sql`을 한 번 적용한다. 새 URL의 발견 시각을 기록할 `first_seen_at` 컬럼이 추가된다. 기존 행의 발견 시각은 비워 둔다.

```sh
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

## 원문 버전과 Outbox

[뉴스 저장과 AI 워커 조회](docs/outbox.md)에서 스키마 적용과 합성 기사 등록을 확인할 수 있다.

## Kafka 발행기

[독립 프로세스 실행과 발행 상태 조회](docs/publisher.md)를 참고한다. 수집기에는 Kafka 연결이 필요 없다.

## 실시간 수집 옵션

기본 실행은 한 번 조회하고 종료한다. `--watch`는 58개 매체를 계속 조회하며 지정한 단일 피드만 더 자주 확인한다. 기존 5분 예약과 상시 실행은 같은 잠금을 사용한다. 상시 실행을 끝내려면 Ctrl+C를 누른다.

```sh
.venv/bin/python crawler.py --watch 한국경제 매일경제 이데일리
```

- 선택한 피드는 새 기사를 저장하거나 한 번에 8건을 처리하면 30초 후 다시 조회한다. 그 외에는 60초, 120초, 240초, 최대 300초까지 대기한다. 나머지 매체는 작업 종료 후 300초를 기다린다. 실제 지연에는 언론사 게시 지연과 처리 시간도 포함된다.
- 서버가 ETag 또는 Last-Modified를 제공하면 조건부 요청을 보낸다. HTTP 304여도 대기열은 처리한다. 5분이 지나면 robots.txt와 피드를 다시 확인한다. 상시 실행 중 403·429·503이 오면 해당 매체는 최소 30분과 Retry-After 중 더 긴 시간 동안 쉰다.
- 브라우저 복구는 Chrome과 `.venv/bin/python -m pip install -r requirements-browser.txt`가 필요하다. 조선일보에서 제목이 일치하고 유료 표시가 없으며 추출문이 비어 있는 기사만 일반 처리 후 최대 5건씩 확인한다. 받은 HTML을 재사용하고 같은 사이트의 `/pf/` 스크립트만 기존 요청 규칙으로 읽는다. 재검증한 신규 기사에는 `raw_data.renderer = crawl4ai`를 남긴다. `--no-browser`로 끌 수 있다. 과거 수집에는 적용하지 않는다.
- 네트워크 요청 없이 Chrome까지 시험하려면 `TEST_CRAWL4AI=1 .venv/bin/python -m unittest tests.test_realtime`을 실행한다.

## 저장과 검증

### 신규 기사

부산일보는 수집 대상에서 제외한다. 기존에 저장한 본문과 버전은 보존한다. 실시간 수집기 시작 시 이 매체의 대기·재시도 URL을, 과거 수집 재개 시 해당 실행의 남은 목록과 기사를 `unsupported`로 전환한다. 본문 보충과 URL 재시도에서도 요청하지 않는다.

첫 문단·광고 뒤 문장이 빠지거나 추천 기사가 섞였는지 확인하려면 [매체별 본문 검증과 기존 기사 점검](docs/news-bodies.md)을 참고한다. `python -m news.body_audit`는 지정한 ID 구간을 읽어 재추출·재수집 후보와 판단 근거를 CSV로 출력한다.

- 등록한 58개 언론사에서 최근 24시간의 공개 기사 목록을 조회한다. 기사 제목이나 시가총액으로 대상을 제한하지 않는다. `news/classification/sections.py`에서 섹션 전용 목록, 섹션 URL, 원문 카테고리 메타데이터와 탐색 경로를 사용한다. 금융·부동산·기업과 산업별 하위 분야를 포함한다. 국제경제·국제금융 외에 국제·세계·외교 목록을 포함하므로 해외 일반 뉴스도 섞일 수 있다. 원자재에는 석유·천연가스·금속·곡물과 에너지·자원 섹션을 포함한다. 포털 노출 여부는 사용하지 않는다.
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

원문이 준비된 기존 문서를 처음 처리하려면 [AI 워커 완료 키와 초기 백필](docs/initial-backfill.md)을 참고한다.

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

### 실시간 지연 측정

`schema.sql` 적용 이후 처음 등록한 URL부터 `first_seen_at`이 기록된다. 첫 구간은 기사 발행부터 대기열 등록까지, 두 번째는 등록부터 본문 확보까지다. 각 배열은 중앙값과 95백분위수다. 최초 가동 시 함께 들어오는 과거 기사는 측정 기간을 좁혀 구분한다.

```sql
SELECT q.publisher, count(*) AS samples,
       percentile_disc(ARRAY[0.5, 0.95]) WITHIN GROUP
         (ORDER BY q.first_seen_at - a.published_at) AS publication_to_queue,
       percentile_disc(ARRAY[0.5, 0.95]) WITHIN GROUP
         (ORDER BY a.content_fetched_at - q.first_seen_at) AS queue_to_body
FROM news.publisher_queue q
JOIN news.news_articles a ON a.id = q.article_id
WHERE a.collection_mode = 'REALTIME'
  AND q.first_seen_at >= a.published_at
  AND a.content_fetched_at >= q.first_seen_at
GROUP BY q.publisher ORDER BY samples DESC;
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

기존 DB의 스키마 적용, 과거 구간 재대조와 기준 시각별 조회는 [거시지표 수정 이력과 격리 테스트](docs/macro.md)를 참고한다.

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

## OpenDART 과거 1년 공시 목록

[OpenDART](https://opendart.fss.or.kr/)에서 발급한 인증키를 저장소 루트의 Git 제외 파일 `.env`에 `DART_API_KEY=발급받은키` 형식으로 저장하거나 같은 이름의 환경변수로 설정한다. DB는 뉴스와 같은 `NEWS_DATABASE_URL`을 사용한다.

```sh
.venv/bin/python -m disclosure --as-of 2026-12-28
```

위 명령은 접수일 기준 2025-12-28부터 2026-12-27까지 수집한다. 종료일은 제외하며 생략하면 한국 시간 오늘을 사용한다. [공시검색](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019001)에서 회사와 시장을 제한하지 않고 정정 전후를 모두 조회한다. 상장사만 조회하려면 저장 후 `market IN ('Y','K','N')`으로 필터링한다. 원문은 다운로드하지 않으며 접수일만으로 공개 시각을 추정하지 않는다.

하루 단위로 API 전체 건수, 고유 접수번호 수, DB 건수가 일치해야 완료 처리한다. 결과 없음(013)은 0건으로 기록한다. 요청 한도(020) 등으로 중단되면 원인을 해결한 뒤 같은 명령을 다시 실행한다. 완료된 날짜도 재조회하려면 `--refresh`를 붙인다. 기존 행은 삭제하지 않으며 재조회 결과에서 기존 접수번호가 사라져 건수가 달라지면 해당 날짜 저장을 취소한다.

```sql
SELECT count(*) AS completed_days, sum(total_count) AS filings
FROM disclosure.crawl_progress
WHERE source = 'DART' AND receipt_date >= DATE '2025-12-28'
  AND receipt_date < DATE '2026-12-28';
```

## OpenDART 공시 원문 ZIP

[공시 버전 저장과 ZIP 복구 절차](docs/dart-outbox.md)를 먼저 확인한다.

목록 적재 후 동일한 종료 경계를 지정한다. 한 번에 처리할 접수번호 수는 기본 20,000개다. API 키의 다른 요청과 재시도도 호출량에 포함되며 실제 제한은 계정마다 다를 수 있다.

```sh
.venv/bin/python -m disclosure.documents --as-of 2026-12-28
```

- 상장사(Y/K/N)의 최신 접수분부터 처리한 뒤 기타법인을 받는다. 대상을 줄여 시험하려면 `--limit 10`을 붙인다.
- [공시서류 원본](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019003)을 `data/dart/접수일/접수번호.zip`에 저장한다. ZIP 내부의 접수번호.xml과 CRC를 확인하고 DB에 상대 경로, 바이트 수, SHA-256을 기록한다. 본문 추출은 별도 작업이다.
- 재실행하면 저장 완료와 API의 자료 없음(013/014)은 건너뛴다. 일시적 오류는 재시도 후 실패하면 retry로 남겨 다음 실행에서 신규 건 이후에 처리한다. 요청 한도(020), HTTP 429, 연속 5건 실패, 디스크 여유 10 GiB 미만이면 중단한다. 같은 접수번호의 다운로드에는 PostgreSQL 잠금을 사용한다.
- 아래 조회에서 pending은 미처리 건수다.

```sql
SELECT coalesce(d.status, 'pending') AS state, d.error_code, count(*) AS filings,
       pg_size_pretty(sum(d.size_bytes)) AS archive_size
FROM disclosure.filings f LEFT JOIN disclosure.documents d USING (source, filing_id)
WHERE f.source = 'DART' AND f.receipt_date BETWEEN '2025-12-28' AND '2026-12-27'
GROUP BY 1, 2;
```

### macOS에서 공시 원문 매일 이어받기

[당일 조회](docs/dart-intraday.md)에서 처음 본 접수번호는 REALTIME으로 등록한다. 기존 01:10 작업은 전날 전체를 다시 대조하고 2025-12-28부터 누락된 날짜를 보충한다. 이때 처음 찾은 공시는 BACKFILL로 처리하고 [최초 수집 경로](docs/dart-outbox.md)를 유지한다. 새벽에 처리할 ZIP은 최대 8,000건이며 목록과 재시도를 합산한 호출 한도에 도달하면 먼저 멈춘다.

```sh
# 최초 한 번만 등록한다. 이미 설치된 plist는 덮어쓰지 않는다.
.venv/bin/python -m disclosure.daily --install

# 등록 상태와 최근 실행 기록 확인
launchctl print "gui/$(id -u)/kr.jay.stock-news.dart-20261228"
tail -n 20 data/dart.log
```

- 로그인할 때도 실행 조건을 확인한다. 한국 시간 01:10 이전이거나 당일 배치가 끝났거나 한도 오류 020을 이미 받았다면 건너뛴다. 예약 작업이 실행될 때 PostgreSQL과 저장소의 가상환경, 인증키를 사용할 수 있어야 한다.
- 과거 작업이 끝나도 신규 공시를 계속 수집한다. 원문 없음은 처리 완료에 포함한다. 수동 원문 명령은 기존처럼 지정일 이전 1년을 처리한다.

### 백업과 이전

[저장소 설정과 양방향 이관](docs/dart-storage.md)에서 객체별 검증과 되돌리기 절차를 확인한다. 아래는 로컬 모드 기준이다.

`disclosure.documents.file_path`에는 저장소 기준 상대 경로가 들어간다. DB를 옮길 때는 **PostgreSQL 백업과 `data/dart/` 디렉터리**를 함께 복사한다. DB의 `saved` 행은 파일이 없어도 재수집 대상에서 제외된다. 복원 후 파일 크기와 SHA-256을 `size_bytes`, `sha256`과 대조한다. `.env`와 `data/`는 Git에 포함되지 않는다.

### 파이프라인 운영 지표

- 언론사 HTTP 호출은 Publisher.get의 실시간·과거 경로에서만 측정한다. 현재 분 포함 60개 분 구간이며 리다이렉트도 별도 시도다. 404 페이지 없음, 429 호출 제한, 403 접근 거부, 503 서비스 불가, 네트워크 오류를 구분한다. Retry-After는 수신한 대기 기한이다. 외부 서비스의 잔여 쿼터, 브라우저 내부 요청, DART 호출은 포함하지 않는다. 모니터는 제한 정책을 변경하지 않는다.
- data/monitor.sqlite3에는 분 단위 카운터, 요청별 소요 시간과 시간 초과 여부, 과거 수집 시작 당시의 저장·대기 건수를 기록한다. 기사 원문과 요청 주소는 기록하지 않는다. 카운터와 지연 표본은 일 단위로 48시간 이전 데이터를 정리한다. 계측 중 오류가 발생하면 로그를 남기고 수집을 계속한다.
- 재개 시 news.crawl_progress의 대상일·페이지와 news.history_queue의 미처리 URL을 재사용한다. 표시되는 다음 목록은 매체별 pending 중 next_try와 id 순 첫 작업이다.
- 과거 existing은 현재 실행 누적, 실시간 기존 ID 재사용은 시작 이후 최근 60개 분 구간이다. 원문 URL 중복 초과분은 전체 저장 행 기준이다.
- 본문 오류 원인은 URL별 마지막 판정을 최종 실패와 재시도 대상으로 나눈다. HTTP 호출 건수와 달리 같은 URL의 재시도가 중복 집계되지 않는다. 실시간은 누적, 과거는 선택된 실행 기준이다. 원인이 없는 이전 기록은 미기록으로 남긴다. 원문 예외 메시지와 주소는 대시보드에 전달하지 않는다.
- 파이낸셜뉴스는 공개 라이프태그 카테고리 첫 페이지에서 실버·건강·라이프의 발행일과 제목을 수집해 news.fn_lifetag에 대조용으로 저장한다. 정상 갱신 후 4분간 재사용한다. 제목의 공백을 정리한 뒤 날짜와 제목이 모두 일치하고 수집 대상 섹션 정보가 없으면 본문 요청 전에 분류 제외한다. 목록 실패나 제목 누락 시 기존 경로를 유지한다. 기존 최종 오류의 라이프태그 일치 수는 참고용 부분집합이다.
- 파이낸셜뉴스 본문 404는 첫 시도에서 발생하면 2시간 후 한 번 더 확인한다. 단, 과거 수집에서 기사 URL의 날짜가 한국 시간 기준 오늘보다 이틀 이상 앞서면 첫 404에서 종료한다. 월별 사이트맵은 제목이 없어 라이프태그 일치를 추정하지 않는다. 다른 매체 및 5xx·통신 오류에는 이 규칙을 적용하지 않는다.
- 본문 성공률은 saved / (saved + 재시도가 끝난 요청 오류·차단·검증 보류)다. 기간 외, 분류 제외, 과거 existing, 미처리는 분모에서 제외한다. 전체 인터넷 기사의 확보율이 아니다.
- 발행일 공백은 한국 시간 기준 해당 매체에 저장된 본문이 0건인 날이다. 작업 기간의 양 끝은 부분 날짜일 수 있다. 수집 미착수와 실제 무발행을 구분할 수 없으므로 장애 판정에 단독 사용하지 않는다.
