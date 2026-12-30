# Kafka 수집 완료 발행기

수집 프로세스와 분리해서 실행한다. [공통 스키마와 테스트 환경](outbox.md)을 준비한 뒤 발행기 의존성을 포함해 설치한다. 테스트에는 모의 Producer와 격리 PostgreSQL을 쓴다.

```sh
.venv/bin/python -m pip install -r requirements-pipeline-test.txt
TEST_PIPELINE=1 .venv/bin/python -m unittest -v tests.test_publisher
```

## 수집기 없이 한 건 발행

비어 있는 실습 DB와 전용 Kafka를 준비한다. 브로커에 documents.collected.realtime과 documents.collected.backfill 토픽이 있어야 한다. NEWS_DATABASE_URL은 해당 실습 DB의 접속 URI, KAFKA_BOOTSTRAP_SERVERS는 해당 브로커의 host:port 목록(쉼표 구분)으로 설정한다. 공유 서비스에서는 실행하지 않는다.

```sh
.venv/bin/python -m pip install -r requirements.txt -r requirements-publisher.txt
: "${NEWS_DATABASE_URL:?set isolated DB}" "${KAFKA_BOOTSTRAP_SERVERS:?set isolated Kafka}"
psql -X -1 -v ON_ERROR_STOP=1 "$NEWS_DATABASE_URL" \
  -f schema.sql -f history.sql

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

키는 `PUBLISHER:{id}`다. `--once`는 두 모드를 합쳐 잠기지 않은 미발행 행 중 가장 오래된 한 건만 시도한다. Kafka 전송이 실패하면 0이 아닌 종료 코드를 반환한다.

## 상시 발행과 토픽별 장애 복구

`.venv/bin/python -m pipeline.publisher`로 시작한다. 발행기 하나가 Kafka Producer 한 개를 공유하고, REALTIME과 BACKFILL에 각각 작업 스레드와 PostgreSQL 연결을 하나씩 사용한다.

1. 각 작업은 자기 `processing_mode`의 미발행 행을 `created_at, event_id` 순으로 한 건 잠근다. 다른 발행기가 잠근 행은 `FOR UPDATE SKIP LOCKED`로 건너뛴다. 대기 건이 없으면 해당 작업만 1초 뒤에 다시 조회한다.
2. 행의 `processing_mode`를 소문자로 바꿔 토픽을 선택한다. `acks=all` 성공 응답 뒤에만 `published_at`을 기록하고 커밋한다. 발행 완료 행도 등록 이력이므로 보존한다.
3. Kafka 전송 실패 시 해당 트랜잭션을 롤백한다. 실패한 작업만 5초 뒤에 다시 시도한다. 백필 응답 대기·재시도 중에도 실시간 작업이 진행되고, 실시간 유입이 계속돼도 백필 작업은 독립적으로 재시도한다. 응답 유실이나 DB 커밋 전 종료 시 기존 키·토픽·이벤트 ID·payload로 중복 전달될 수 있어 소비자는 버전 키로 중복을 막아야 한다.

같은 모드에서 가장 오래된 행이 계속 실패하면 발행기 한 대에서는 해당 모드의 후속 행도 기다린다. 공통 브로커나 DB 전체의 장애는 두 작업 모두에 영향을 줄 수 있다.

기존 DB에는 최신 `schema.sql`을 적용해 모드별 미발행 행 조회용 인덱스 `outbox_pending_by_mode`를 추가한다. 큰 테이블에서 쓰기 잠금 시간을 줄이려면 다음 인덱스를 먼저 별도 트랜잭션 블록 밖에서 생성한다.

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS outbox_pending_by_mode
    ON pipeline.outbox(processing_mode,created_at,event_id) WHERE published_at IS NULL;
```

### 한쪽 토픽 장애 시험

위의 `tests.test_publisher`는 모의 Producer로 백필 응답을 보류하고 두 번 실패시킨다. 실시간 행의 커밋, 백필 재전송 내용, 여러 발행기의 동시 선점 방지를 격리 DB에서 확인한다.

실제 전송 시험에는 토픽 자동 생성을 끈 전용 브로커와 빈 실습 DB를 사용한다.

1. `documents.collected.realtime`만 생성한다. 위 합성 기사 INSERT에 `collection_mode`를 추가해 BACKFILL 한 건을 먼저 등록한 뒤 다른 `external_id`와 URL로 REALTIME 한 건을 등록한다.
2. 상시 발행기를 시작한다. 백필 전송 실패가 반복되는 동안 실시간 기사를 추가한다. 아래 조회에서 실시간 완료 건수만 증가하고 백필 한 건은 미발행 상태로 남는지 확인한다.
3. `documents.collected.backfill`을 생성한다. 발행기 재시작 없이 백필이 완료되고 Kafka 레코드의 키와 값이 원래 Outbox의 `source:document_id`와 `payload`에 일치하는지 대조한다.

```sql
SELECT processing_mode, count(published_at) AS published,
       count(*) FILTER (WHERE published_at IS NULL) AS pending,
       now() - min(created_at) FILTER (WHERE published_at IS NULL) AS oldest_wait
FROM pipeline.outbox GROUP BY processing_mode;
```

## 공시 전달 확인

일일 수집이 등록한 신규 공시는 `documents.collected.realtime`, 과거 보충과 초기 백필은 `documents.collected.backfill`로 보낸다. 예전에 실시간으로 확보한 공시도 초기 백필의 처리 모드는 BACKFILL이다. 발행기는 접수일이나 수집 이력으로 토픽을 다시 정하지 않는다. 두 경로에서 키는 모두 `DART:{접수번호}`이다.
