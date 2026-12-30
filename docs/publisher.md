# Kafka 수집 완료 발행기

수집 프로세스와 분리해서 실행한다. [공통 스키마와 테스트 환경](outbox.md)을 준비한 뒤 발행기 의존성을 포함해 설치한다. 테스트에는 모의 Producer와 격리 PostgreSQL을 쓴다.

```sh
.venv/bin/python -m pip install -r requirements-pipeline-test.txt
TEST_PIPELINE=1 .venv/bin/python -m unittest -v tests.test_publisher
```

[일괄 발행 설정과 격리 벤치마크](publisher-batch.md)에서 `PUBLISHER_BATCH_SIZE`와 유휴 대기 비용을 확인한다.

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

키는 PUBLISHER와 반환된 id를 콜론으로 이은 문자열이다. 해당 실시간 토픽에 저장된 payload 한 건이 발행된다. --once는 대기 중인 가장 오래된 한 건만 시도한다. 상시 실행은 `.venv/bin/python -m pipeline.publisher`로 시작한다. 잠근 행은 다른 발행기가 건너뛴다. processing_mode만 소문자로 변환해 토픽을 고른다. acks=all 응답 뒤에 published_at을 기록한다. 응답 유실이나 DB 커밋 전 종료 시 같은 ID와 payload로 중복 전달될 수 있다. 소비자는 버전 키로 중복을 막아야 한다. 발행 완료 행도 등록 이력이므로 보존한다.

```sql
SELECT count(*) AS pending, now()-min(created_at) AS oldest_wait
FROM pipeline.outbox WHERE published_at IS NULL;
```

## 공시 전달 확인

실시간 경로로 등록한 신규 공시는 `documents.collected.realtime`, 과거 보충과 초기 백필은 `documents.collected.backfill`로 보낸다. 예전에 실시간으로 확보한 공시도 초기 백필의 처리 모드는 BACKFILL이다. 발행기는 접수일이나 수집 이력으로 토픽을 다시 정하지 않는다. 두 경로에서 키는 모두 `DART:{접수번호}`이다.
