# 뉴스·공시 수집 완료 이벤트

[공통 계약 v1](document-pipeline-v1/README.md)의 2·3·5절을 따른다. PostgreSQL 14 이상, Python 3.11 이상에서 사용한다. 저장 전에 루트에서 다음 순서로 적용한다. 수집기와 발행기는 별도 프로세스로 배포한다.

## 격리 검증

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-pipeline-test.txt
TEST_PIPELINE=1 .venv/bin/python -m unittest -v
```

일반 사용자로 실행한다. PATH에 initdb와 pg_ctl이 필요하다. 테스트는 임시 디렉터리에 전용 Unix 소켓만 여는 PostgreSQL을 만들고 종료한다. Kafka는 모의 Producer를 쓴다. Chrome 선택 테스트는 requirements-browser.txt와 Chrome을 준비한 뒤 TEST_CRAWL4AI=1로 실행한다.

## 수집기 없이 한 건 발행

비어 있는 실습 DB와 전용 Kafka를 준비한다. 브로커에 documents.collected.realtime과 documents.collected.backfill 토픽이 있어야 한다. NEWS_DATABASE_URL은 해당 실습 DB의 접속 URI, KAFKA_BOOTSTRAP_SERVERS는 해당 브로커의 host:port 목록(쉼표 구분)으로 설정한다. 공유 서비스에서는 실행하지 않는다.

```sh
.venv/bin/python -m pip install -r requirements.txt -r requirements-publisher.txt
: "${NEWS_DATABASE_URL:?set isolated DB}" "${KAFKA_BOOTSTRAP_SERVERS:?set isolated Kafka}"
psql -X -1 -v ON_ERROR_STOP=1 "$NEWS_DATABASE_URL" \
  -f schema.sql -f history.sql -f disclosure/schema.sql -f disclosure/documents.sql

psql -X -v ON_ERROR_STOP=1 "$NEWS_DATABASE_URL" <<'SQL'
INSERT INTO news.news_articles
  (source,external_id,title,publisher,url,published_at,raw_data,content,content_status)
VALUES ('PUBLISHER','demo-1','합성 기사','예시일보','https://example.org/demo',
        '2026-12-30T00:00:00Z','{}','가상전자 실적 발표','saved')
RETURNING id;
SELECT event_id,processing_mode,published_at FROM pipeline.outbox;
SQL
.venv/bin/python -m pipeline.publisher --once
psql -X "$NEWS_DATABASE_URL" -c 'SELECT event_id,published_at FROM pipeline.outbox'
```

키는 PUBLISHER와 반환된 id를 콜론으로 이은 문자열이다. 해당 실시간 토픽에 저장된 payload 한 건이 발행된다. --once는 대기 중인 가장 오래된 한 건만 시도한다. 상시 실행은 `.venv/bin/python -m pipeline.publisher`로 시작한다. 잠근 행은 다른 발행기가 건너뛴다. processing_mode만 소문자로 변환해 토픽을 고른다. acks=all 응답 뒤에 published_at을 기록한다. 응답 유실이나 DB 커밋 전 종료 시 같은 ID와 payload로 중복 전달될 수 있다. 소비자는 버전 키로 중복을 막아야 한다. 발행 완료 행도 등록 이력이므로 보존한다.

```sql
SELECT count(*) AS pending, now()-min(created_at) AS oldest_wait
FROM pipeline.outbox WHERE published_at IS NULL;
```

## 저장과 조회

- schema.sql의 article_saved 트리거가 direct.store_article, history.article, bodies.persist의 INSERT와 UPDATE를 처리한다. 본문이 처음 준비되면 버전 1이다. 제목, 매체, URL, 발행 시각(UTC), 본문을 비교한다. 기존 원문이 버전 도입 전에 저장됐다면 수정 직전 값을 먼저 보존한다. 수집 시각만 바뀌면 새 이벤트가 없다. 과거 수집은 기존 행을 보충할 때도 트랜잭션 안에서 BACKFILL을 지정한다.
- 공시 목록은 이벤트를 만들지 않는다. 현재 기간 소급 수집은 BACKFILL이다. disclosure.documents.save는 접수번호 XML과 CRC를 검사하고 새 파일을 원자적으로 연결한다. saved 메타데이터와 실제 파일의 크기·SHA-256·CRC를 대조한 뒤 버전과 Outbox를 같은 트랜잭션에서 커밋한다. 같은 접수번호에 새 바이트가 주어지면 접수번호.해시.zip에 보존한다. 기존 saved 건은 정기 실행이 다시 다운로드하지 않는다.
- 첫 ZIP 저장과 DB 커밋 사이에 중단되면 같은 기간으로 수집을 재실행한다. 로컬 파일을 재검증해 사용한다. 변경 파일처럼 이미 saved인 건은 DB의 현재 경로와 해시, 디스크의 미등록 파일 및 원래 작업 모드를 확인한다. 최신 파일을 확인한 뒤 아래처럼 명시적으로 복구한다. 과거 파일을 지정하면 그 입력이 새 버전이 될 수 있다. DART_API_KEY는 복구에 필요 없다.

```sh
.venv/bin/python -m disclosure.documents --recover "$FILING_ID" "$SHA256" --recovery-mode BACKFILL
```

백엔드는 pipeline 스키마 USAGE와 document_versions 뷰 SELECT만 부여한 읽기 계정으로 raw_ref의 키를 그대로 바인딩한다. 결과가 없을 때 최신 버전으로 대체하지 않는다. document_type과 collection_mode를 이벤트와 대조하고 input을 그대로 사용한다.

```sql
PREPARE read_document(text,text,integer) AS
SELECT document_type,collection_mode,input FROM pipeline.document_versions
WHERE source=$1 AND document_id=$2 AND document_version=$3;
EXECUTE read_document('PUBLISHER','101',1);
```

공시 file_path의 data/dart/는 뷰 입력 생성 시 한 번만 제거한다. AI의 DART_ARCHIVE_ROOT에 수집기의 data/dart를 읽기 전용으로 마운트하고 파일 읽기 권한을 확인한다. 백업 시 이전 ZIP도 포함한다.

## 초기 백필

신규 동시 저장을 먼저 가동한다. 백엔드에서 정규화 저장이 완료된 키의 전체 목록을 UTF-8 CSV로 제공받는다. 아래는 백엔드 논리 테이블 기준의 내보내기 예다.

```sql
COPY (SELECT DISTINCT source, document_id, document_version
      FROM normalized_documents) TO STDOUT WITH (FORMAT csv, HEADER true);
```

헤더는 source,document_id,document_version이다. 문서 ID의 앞자리 0을 보존한다. 완료 목록의 범위와 시점을 확인할 수 없으면 등록을 보류한다. 빈 목록은 백엔드 완료 건수가 실제 0인 경우에만 사용한다. 완료 건은 매번 최신 전체 목록에 포함해야 한다.

```sh
.venv/bin/python -m pipeline.backfill --completed "$COMPLETED_CSV"
```

completed_keys가 외부 형식을 검증하고 reconcile은 세 값의 튜플 목록을 받는다. 두 DB 연결 중 하나로 REPEATABLE READ 스냅샷을 읽고 다른 연결로 건별 커밋한다. 기존 원문 행은 그대로 두고 필요한 버전 스냅샷을 만든다. 손상·누락 파일은 제외하며 invalid archives 건수로 확인한다. 완료 키와 등록 이력이 모두 없는 경우에만 BACKFILL로 등록한다. collection_mode는 NULL을 포함해 유지한다. 중단 후 같은 방식으로 재실행할 수 있다. 동시 등록 시 모드를 제외한 고유 키가 최초 이벤트를 보존한다.
