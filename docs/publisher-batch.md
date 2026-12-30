# 모드별 Outbox 일괄 발행

[발행기 실행](publisher.md)에서 `NEWS_DATABASE_URL`과 `KAFKA_BOOTSTRAP_SERVERS`를 준비한다. 상시 실행 시 실시간과 백필은 각자 스레드·Kafka Producer·DB 연결·대기 시간을 갖는다. [PR #38](https://github.com/jungle4team/stock-news-crawler/pull/38)에서 분리한 두 작업에 각각 배치 발행을 적용한다.

## 설정

| 모드 | 한 번에 잠그는 최대 건수 | 첫 유휴 대기(초) | 최대 유휴 대기(초) |
| --- | --- | --- | --- |
| REALTIME | `PUBLISHER_REALTIME_BATCH_SIZE` = 8 | `PUBLISHER_REALTIME_MIN_IDLE_S` = 0.5 | `PUBLISHER_REALTIME_MAX_IDLE_S` = 1 |
| BACKFILL | `PUBLISHER_BACKFILL_BATCH_SIZE` = 32 | `PUBLISHER_BACKFILL_MIN_IDLE_S` = 0.5 | `PUBLISHER_BACKFILL_MAX_IDLE_S` = 3 |

- 배치 크기는 1~256의 정수다. 모드별 설정 → 공통 `PUBLISHER_BATCH_SIZE` → 표의 기본값 순으로 사용한다. 예를 들어 공통값 64에 실시간만 4로 지정하면 실시간은 최대 4건, 백필은 최대 64건을 처리한다.
- 대기 시간은 시스템이 지원하는 양의 유한한 초 단위 값이다. 최소값이 최대값 이하여야 한다. 최대값만 0.5초보다 작게 지정하면 첫 대기도 그 값으로 맞춘다. 두 값을 같게 두면 고정 간격으로 조회한다.
- 상시 실행은 두 모드의 설정을 먼저 검증한다. 잘못된 경우 환경변수 이름을 표시하고 두 작업을 시작하기 전에 종료한다. 변경 사항은 재시작할 때 적용한다. `--once`는 이 설정을 건너뛰고 두 모드에서 잠기지 않은 가장 오래된 미발행 한 건만 시도한다.

예를 들어 실시간의 최대 대기를 0.5초로 짧게 유지하고 백필 배치를 64건으로 늘리려면 다음과 같이 실행한다.

```sh
PUBLISHER_REALTIME_MIN_IDLE_S=0.1 PUBLISHER_REALTIME_MAX_IDLE_S=0.5 \
PUBLISHER_BACKFILL_BATCH_SIZE=64 python -m pipeline.publisher
```

## 한 배치의 처리 순서

1. 각 작업은 자기 `processing_mode`에서 `created_at, event_id` 순으로 배치 상한까지 조회한다. `FOR UPDATE SKIP LOCKED`로 다른 발행기가 처리 중인 행은 건너뛴다. 한 건만 있어도 즉시 전송한다.
2. 행마다 `documents.collected.{mode}` 토픽에 기존 `source:document_id` 키와 payload로 비동기 전송한다. `send()`가 Kafka 오류나 타임아웃으로 실패하면 뒤의 행은 미발행으로 두고 이미 보낸 건의 결과를 확인한다.
3. 각 전송의 `acks=all` 성공을 확인한 ID만 함께 갱신하고 커밋한다. 예를 들어 A·B·C 중 B의 응답만 유실되면 A·C는 완료되고 B만 재시도한다. 성공이 없으면 롤백한다. 커밋 전에 중단되면 배치 전체가 재전송될 수 있다. 재시도는 동일한 이벤트 ID·토픽·키·payload를 사용한다. 소비자는 원문 버전 키로 중복을 막는다.
4. 처리 직후에는 즉시 다음 배치를 조회한다. 빈 조회가 이어지면 실시간은 기본 0.5 → 1 → 1초, 백필은 0.5 → 1 → 2 → 3 → 3초로 대기한다. 발행 후 해당 모드의 첫 대기로 초기화한다. 오류가 발생한 모드는 별도로 5초 뒤 재시도한다.

## 격리 벤치마크 재현

임시 PostgreSQL용 `initdb`와 `pg_ctl`, 로컬 Docker에 미리 준비한 `apache/kafka:4.3.2` 이미지가 필요하다. 테스트는 임시 Unix 소켓의 PostgreSQL과 무작위 루프백 포트의 새 컨테이너를 사용한다. 기존 DB와 브로커 주소는 사용하지 않는다. Kafka 소비자는 `group_id=None`, `enable_auto_commit=False`로 읽는다. 종료 시 이번에 시작한 DB와 컨테이너만 정리한다.

```sh
python -m pip install -r requirements-pipeline-test.txt
TEST_PIPELINE=1 python -B -m unittest tests.test_publisher tests.test_publisher_batch
TEST_PIPELINE=1 python -B -m tests.benchmark_publisher
```

[기준 main 발행기](https://github.com/jungle4team/stock-news-crawler/blob/e33822744bf6ff40d8970f2f286b14039ff00f39/pipeline/publisher.py)의 모드별 단건 트랜잭션을 `baseline()`에 재현했다. 두 버전 모두 독립 Producer 두 개와 DB 연결 두 개를 사용한다. 배치 크기는 벤치마크가 직접 지정한다. 이전의 단일 Producer 측정 결과와 비교할 때는 실행 구조가 달라진 점에 유의한다.

### 적체 상황

매회 합성 BACKFILL 1,000건을 먼저 등록한 뒤 REALTIME 100건을 등록한다. 연결과 토픽을 준비한 뒤 두 작업이 동시에 발행을 시작한다. 아래는 PostgreSQL 17.10, 단일 Kafka 4.3.2 브로커, 토픽당 3개 파티션, kafka-python 2.3.3에서 순서를 바꿔 3회씩 실행한 지표별 중앙값이다.

| 실시간 / 백필 상한 | 합계 건/초 | 실시간 대기 p95 (ms) | 실시간 트랜잭션 p95 (ms) | 백필 트랜잭션 p95 (ms) |
| --- | ---: | ---: | ---: | ---: |
| 기존 1 / 1 | 1,716 | 84.08 | 1.56 | 0.86 |
| 1 / 32 | 9,392 | 116.83 | 2.27 | 3.91 |
| 8 / 8 | 7,056 | 22.61 | 3.16 | 2.05 |
| **기본 8 / 32** | **13,640** | **33.67** | **3.71** | **3.53** |
| 8 / 128 | 16,814 | 51.92 | 7.69 | 11.31 |
| 32 / 32 | 12,102 | 15.34 | 5.51 | 4.12 |

- 처리량은 첫 작업 시작부터 두 작업의 마지막 커밋까지의 시간으로 계산한다. 실시간 대기는 Outbox의 `published_at - created_at`이다. 트랜잭션은 조회 시작 전부터 커밋 응답까지의 경과 시간으로, 실제 행 잠금 시간의 상한에 가깝다.
- 기본값의 처리량은 기존의 약 7.9배다. 8 / 128은 처리량이 높지만 백필 트랜잭션과 실시간 대기가 길어졌다. 32 / 32는 이 부하에서 실시간 대기가 가장 짧았지만 실시간 트랜잭션이 길어졌다. 기본값은 한 번에 잠그는 실시간 행 수와 양쪽의 처리량을 함께 고려했다.

### 유휴 상태

두 작업을 10초간 비워 조회 횟수를 센다. 10초가 지난 뒤 첫 빈 조회 직후 각 모드에 한 건을 넣어 최대 대기 간격을 거치게 했다. 도착 지연은 모드별 한 번씩 측정했다.

| 설정 | 실시간 조회 | 백필 조회 | 실시간 완료 (ms) | 백필 완료 (ms) |
| --- | ---: | ---: | ---: | ---: |
| 기존 고정 1초 | 10 | 10 | 1,023.84 | 1,023.84 |
| 기본값 | 11 | 6 | 1,019.23 | 3,015.15 |

10초간 합계 조회는 20회에서 17회로 줄었다. 실시간은 첫 간격이 0.5초여서 한 번 더 조회했다. 백필은 유휴 직후 첫 처리까지 약 2초 더 걸렸다. 최대 대기 설정은 조회 사이의 대기만 제한한다. DB·Kafka 처리와 스케줄링 시간도 전체 지연에 포함된다.

적체 19,800건과 유휴 직후 4건 모두 원문 버전과 완료 행을 연결하고 Kafka 수신 이벤트의 ID·토픽·키·payload를 대조했다.

### 별도 장애 실험

[한쪽 토픽 장애 시험](publisher.md#한쪽-토픽-장애-시험) 절차를 전용 단일 브로커에서 별도로 실행했다. 기본 설정의 상시 발행기를 사용했다. 한 토픽의 `max.message.bytes`를 128로 제한하고 16건을 넣었다. `MessageSizeTooLargeError`를 확인한 뒤 반대 모드에 100건을 추가했다. 완료를 확인한 후 제한을 해제하고 방향을 바꿔 반복했다.

| 전송 거부 토픽 | 제한 중 반대 모드 완료 | 반대 모드 대기 p95 | 제한 해제 후 완료 |
| --- | ---: | ---: | ---: |
| BACKFILL | REALTIME 100/100 | 447.21 ms | BACKFILL 16/16 |
| REALTIME | BACKFILL 100/100 | 422.71 ms | REALTIME 16/16 |

제한된 모드의 16건은 실패 중 모두 미완료였고 해제 후 재시작 없이 발행됐다. 총 232건의 수신값을 대조했다. 이 실험의 대기 시간에는 반대 작업의 유휴 대기도 포함된다. 로컬 결과로 운영 부하나 다중 브로커 장애 시 지연을 보장할 수 없다.
