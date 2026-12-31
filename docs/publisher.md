# Kafka 수집 완료 발행기

수집 프로세스와 분리해서 실행한다. [공통 스키마와 테스트 환경](outbox.md)을 준비한 뒤 발행기 의존성을 포함해 설치한다. 테스트에는 모의 Producer와 격리 PostgreSQL을 쓴다.

```sh
.venv/bin/python -m pip install -r requirements-pipeline-test.txt
TEST_PIPELINE=1 .venv/bin/python -m unittest -v tests.test_publisher tests.test_publisher_batch
```

[모드별 설정과 격리 벤치마크](publisher-batch.md)에서 배치 크기와 유휴 대기 시간을 조정하는 방법을 확인한다.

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

키는 `PUBLISHER:{id}`다. `--once`는 Producer 하나(`collected-once`)로 두 모드를 합쳐 잠기지 않은 미발행 행 중 가장 오래된 한 건만 시도한다. Kafka 전송이 실패하면 0이 아닌 종료 코드를 반환한다.

## 상시 발행과 토픽별 장애 복구

`.venv/bin/python -m pipeline.publisher`로 시작한다. 한 프로세스에서 REALTIME과 BACKFILL 작업을 실행한다. 각 작업은 자기 스레드에서 전용 Kafka Producer와 PostgreSQL 연결을 만든다. 한쪽이 Kafka 연결을 기다리는 중에도 다른 쪽은 시작할 수 있다. 공통 환경변수 중 하나라도 비어 있으면 작업 시작 전에 종료한다.

| 처리 모드 | Producer `client_id` | Kafka 토픽 |
| --- | --- | --- |
| REALTIME | `collected-realtime` | `documents.collected.realtime` |
| BACKFILL | `collected-backfill` | `documents.collected.backfill` |

1. 각 작업은 자기 `processing_mode`의 미발행 행을 `created_at, event_id` 순으로 잠근다. 기본 상한은 REALTIME 8건, BACKFILL 32건이다. 다른 발행기가 잠근 행은 `FOR UPDATE SKIP LOCKED`로 건너뛴다. 결과가 비면 해당 작업의 조회 간격만 0.5초부터 2배씩 늘린다. 기본 최대 간격은 각각 1초, 3초다.
2. 각 행의 `processing_mode`로 토픽을 정하고 한 건씩 비동기 전송한다. 개별 `acks=all` 성공을 확인한 행의 `published_at`만 한 번에 갱신하고 커밋한다. 발행 완료 행도 등록 이력이므로 보존한다.
3. Kafka 오류나 타임아웃이 발생해도 이미 보낸 건의 응답을 확인한다. 성공한 건이 없으면 롤백한다. 일부만 성공하면 그 건들을 커밋한 뒤 실패를 알린다. Producer 초기화, 전송 또는 DB 작업이 실패한 모드만 5초 뒤 재시도한다. Kafka·DB 오류와 타임아웃에서는 기존 Producer를 재사용한다. 응답 유실이나 DB 커밋 전 종료 시 같은 키·토픽·이벤트 ID·payload로 중복 전달될 수 있어 소비자는 버전 키로 중복을 막아야 한다.
4. 그 밖의 예외가 발생하면 실패한 모드의 Producer만 닫고 다시 만든다. 닫기에 실패하면 송신 스레드가 남아 있을 수 있어 기존 인스턴스로 재시도한다. 다른 모드의 작업과 연결은 계속 유지한다.

Ctrl+C로 전체를 중단하면 실행 중인 DB 쿼리 취소를 시도하고 두 작업을 합쳐 최대 2초 기다린다. 미완료 행은 다음 실행에서 다시 발행할 수 있다. 한 모드에서 동기 전송 실패가 반복되면 그 뒤의 행도 기다릴 수 있다. 응답이 엇갈리면 같은 모드에서도 뒤의 행이 먼저 완료될 수 있다. 프로세스 종료와 공통 브로커·DB 전체의 장애는 두 모드 모두에 영향을 줄 수 있다.

기존 DB에는 최신 `schema.sql`을 적용해 모드별 미발행 행 조회용 인덱스 `outbox_pending_by_mode`를 추가한다. 큰 테이블에서 쓰기 잠금 시간을 줄이려면 다음 인덱스를 먼저 별도 트랜잭션 블록 밖에서 생성한다.

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS outbox_pending_by_mode
    ON pipeline.outbox(processing_mode,created_at,event_id) WHERE published_at IS NULL;
```

### 한쪽 토픽 장애 시험

위의 `tests.test_publisher`와 `tests.test_publisher_batch`는 모의 Producer와 격리 DB에서 다음을 확인한다.

- 모드별 배치 상한과 유휴 간격, 빈 조회 후 대기 증가와 발행 후 초기화
- 백필 Producer 초기화 실패·부분 응답 유실 중 실시간 발행, 복구 후 미완료 이벤트만 재전송
- 실시간 Producer의 예기치 않은 예외·종료 지연 중 백필 발행, 실시간 Producer만 교체
- 여러 발행기의 동시 선점 방지, 송신 스레드 누적 방지, DB 잠금 중 Ctrl+C 처리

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

양방향 시험은 두 토픽을 모두 만든 뒤 한 번에 한 토픽의 `max.message.bytes`만 합성 이벤트보다 작게 설정한다. 해당 모드의 `MessageSizeTooLargeError`와 반대쪽의 정상 발행을 확인한 뒤 제한을 원복한다. 미발행 건이 처리되면 다른 토픽에서도 반복한다.

## 공시 전달 확인

실시간 경로로 등록한 신규 공시는 `documents.collected.realtime`, 과거 보충과 초기 백필은 `documents.collected.backfill`로 보낸다. 예전에 실시간으로 확보한 공시도 초기 백필의 처리 모드는 BACKFILL이다. 발행기는 접수일이나 수집 이력으로 토픽을 다시 정하지 않는다. 두 경로에서 키는 모두 `DART:{접수번호}`이다.
