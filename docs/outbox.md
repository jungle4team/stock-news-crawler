# 뉴스 원문 버전과 수집 Outbox

[공통 계약 v1](document-pipeline-v1/README.md)의 2·3·5절을 따른다. PostgreSQL 14 이상, Python 3.11 이상을 사용한다. 신규 수집 전에 루트의 schema.sql을 적용한다. 과거 수집에는 history.sql도 적용한다.

발행 시각과 버전별 수집 시각을 구분하는 방법은 [시각의 의미와 시점 조회](version-times.md)를 참고한다.

## 격리 검증

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-pipeline-test.txt
TEST_PIPELINE=1 .venv/bin/python -m unittest -v tests.test_news_outbox
```

macOS에서 `LANG`과 `LC_ALL`이 비어 있으면 `initdb`가 성공한 뒤에도 `pg_ctl start`에서 테스트용 PostgreSQL 서버가 시작되지 않을 수 있다. 로그에 `postmaster became multithreaded during startup`이 나오면 해당 명령에만 로케일을 지정해 다시 실행한다.

```sh
LC_ALL=en_US.UTF-8 TEST_PIPELINE=1 .venv/bin/python -m unittest -v tests.test_news_outbox
```

일반 사용자로 실행한다. PATH에 initdb와 pg_ctl이 필요하다. 테스트는 임시 디렉터리에 전용 Unix 소켓만 여는 PostgreSQL을 만들고 종료한다. Chrome 선택 테스트는 requirements-browser.txt와 Chrome을 준비한 뒤 TEST_CRAWL4AI=1로 실행한다.

## 수집기 없이 합성 기사 한 건 등록

NEWS_DATABASE_URL을 빈 실습 DB로 지정한다. 실행 후 미발행 이벤트 한 건과 해당 원문 버전을 확인한다. 공유 DB에서는 실행하지 않는다.

```sh
: "${NEWS_DATABASE_URL:?set isolated DB}"
psql -X -1 -v ON_ERROR_STOP=1 "$NEWS_DATABASE_URL" -f schema.sql -f history.sql
psql -X -v ON_ERROR_STOP=1 "$NEWS_DATABASE_URL" <<'SQL'
INSERT INTO news.news_articles
  (source,external_id,title,publisher,url,published_at,raw_data,content,content_status)
VALUES ('PUBLISHER','demo-1','합성 기사','예시일보','https://example.org/demo',
        '2026-12-30T00:00:00Z','{}','가상전자 실적 발표','saved')
RETURNING id;
SELECT event_id,processing_mode,published_at FROM pipeline.outbox;
SQL
```

## 저장과 조회

`schema.sql`의 `article_saved` 트리거가 `direct.store_article`, `history.article`, `bodies.persist`의 INSERT와 UPDATE를 처리한다. 본문이 처음 준비되면 버전 1이다. 제목, 매체, URL, 발행 시각(UTC), 본문을 비교한다. 기존 원문이 버전 도입 전에 저장됐다면 수정 직전 값을 먼저 보존한다. 수집 시각만 바뀌면 새 이벤트가 없다.

- 실시간·과거 수집과 브라우저 재시도는 `news.direct.read_page`에서 목록 제목을 대조한 뒤 일치하는 원문 제목을 `og:title`, `h1`, `title` 순으로 선택한다. 목록에만 붙은 `[속보]`는 나머지 문구가 정규화한 원문 제목 전체와 같을 때만 대조에서 제외한다. 같은 페이지를 다른 목록에서 발견해도 저장 제목은 동일하다. 언론사가 원문 제목을 실제로 변경한 경우에는 본문이 같아도 새 버전을 등록한다.
- 실시간 수집은 기존 기사의 `published_at`을 보존한다. 예를 들어 과거 수집으로 저장한 기사와 RSS 목록의 발행 시각이 40초 차이 나도 같은 기사를 다시 저장하면 버전 1만 남는다. 이후 본문이 바뀌면 기존 발행 시각을 유지한 채 버전 2와 실시간 이벤트를 기록한다.
- 과거 수집과 본문 복구(`--bodies-only`, `--retry-urls`)는 해당 트랜잭션에서만 `processing_mode=BACKFILL`을 지정한다. 기존 행의 `collection_mode`는 NULL을 포함해 그대로 둔다. 실시간 수집 중 처음 본문을 채우면 `REALTIME`으로 처리한다.
- 실시간 수집은 언론사 URL이 이미 `PUBLISHER`의 외부 ID로 등록돼 있으면 그 행을 갱신한다. `NAVER` 기사는 본문 유무와 관계없이 같은 매체에서 정규화한 제목이 일치하고 기존 요약과 새 본문이 `check_text`를 통과한 후보가 한 건일 때만 갱신한다. URL이 재사용됐거나 후보를 확정할 수 없으면 기존 `NAVER` 행을 보존하고 검증된 언론사 기사를 별도 `PUBLISHER` 행으로 저장한다.
- 과거 수집에서 URL이 같은 빈 행에 본문을 붙이려면 정규화한 제목이 일치하고 기존 요약과 본문이 `check_text` 검증을 통과해야 한다. 검증을 통과한 행이 정확히 하나일 때만 보충한다. 요약이 없거나 어느 기사인지 확정할 수 없으면 대기열을 `unverified`로 마치고 원문과 이벤트를 추가하지 않는다.

트리거가 같은 트랜잭션에서 pipeline.snapshots와 pipeline.outbox를 함께 기록한다. 실패하면 원문 변경까지 롤백된다. collection_mode는 원래 수집 이력이고 processing_mode는 이번 작업 경로다. 이벤트의 고유 키는 출처, 문서 ID, 버전, 이벤트 종류로 구성해 최초 등록 경로를 보존한다.

[AI 워커 #26](https://github.com/jungle4team/ai/issues/26)은 `pipeline` 스키마의 `USAGE`와 `document_versions` 뷰의 `SELECT`만 부여한 읽기 계정으로 `raw_ref`의 키를 그대로 바인딩한다. 결과가 없을 때 최신 버전으로 대체하지 않는다. document_type과 collection_mode를 이벤트와 대조하고 input을 그대로 사용한다.

```sql
PREPARE read_document(text,text,integer) AS
SELECT document_type,collection_mode,input FROM pipeline.document_versions
WHERE source=$1 AND document_id=$2 AND document_version=$3;
-- 빈 DB의 첫 기사 기준. 실제로는 INSERT가 반환한 id를 사용한다.
EXECUTE read_document('PUBLISHER','1',1);
```
