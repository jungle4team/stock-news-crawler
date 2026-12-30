# 공시 ZIP 저장과 중단 복구

[뉴스와 공통 스키마](outbox.md)의 테스트 환경을 준비한다. 아래 SQL은 비어 있는 실습 DB에서 초기화 순서를 확인하는 용도다. 테스트는 별도의 임시 PostgreSQL과 합성 ZIP을 사용한다.

```sh
: "${NEWS_DATABASE_URL:?set isolated DB}"
psql -X -1 -v ON_ERROR_STOP=1 "$NEWS_DATABASE_URL" -f schema.sql -f disclosure/schema.sql -f disclosure/documents.sql
TEST_PIPELINE=1 .venv/bin/python -m unittest -v tests.test_dart_outbox
```

## 신규 공시와 과거 보충

| 최초 수집 경로 | 최초 저장 시 collection_mode | Outbox processing_mode |
| --- | --- | --- |
| 일일 배치에서 한국 시간 전날 접수된 신규 공시 | REALTIME | REALTIME |
| 이전 날짜 누락분 또는 수동 `--as-of` 소급 수집 | BACKFILL | BACKFILL |
| 이미 저장된 원문의 초기 백필 | 기존 값 또는 NULL 유지 | BACKFILL |

매일 01:10 배치가 12월 30일에 실행되면 12월 29일 신규 접수분은 실시간, 12월 28일 누락분은 과거 처리 대상이다. `prioritize_from`은 다운로드 순서에만 쓰인다. 실시간 토픽을 사용해도 수집 주기는 하루 한 번이다.

1. `disclosure.daily`가 목록을 보충하고 전날을 `realtime_day`로 넘긴다. 수동 소급 명령은 이 값을 넘기지 않는다.
2. `disclosure.documents.run`은 다운로드 한도 적용 전에 전날 접수분 중 처리 이력이 없는 건을 `disclosure.filings.archive_request_mode`에 REALTIME으로 표시한다. 목록만으로 이벤트를 만들지 않는다. 과거 수집 실패 건은 실시간으로 전환하지 않는다.
3. 최초 ZIP 저장 시 요청이 있으면 해당 모드를 우선한다. 한도 초과, 네트워크 재시도, 중단 후 재실행이나 수동 복구에도 요청이 유지된다. 기존 saved 건의 수집 이력은 유지한다. 발행기는 Outbox의 처리 모드로 토픽을 결정한다.

수동 소급과 과거 누락분은 한도 안에서 실제 다운로드를 시작할 건만 선택하고, 네트워크 요청 전에 별도 자동 커밋으로 BACKFILL을 기록한다. 먼저 지정된 모드는 변경하지 않는다. 파일 설치 후 DB 롤백이 발생해도 다음 실행은 최초 모드를 유지한다. 예약 자체는 원문 저장이나 이벤트 등록이 아니다.

## 파일과 DB 대조

- 공시 목록은 이벤트를 만들지 않는다. disclosure.documents.save는 접수번호 XML과 CRC를 검사하고 새 파일을 원자적으로 연결한다. saved 메타데이터와 실제 파일의 크기·SHA-256·CRC를 대조한 뒤 버전과 Outbox를 같은 트랜잭션에서 커밋한다. 같은 접수번호에 새 바이트가 주어지면 접수번호.해시.zip에 보존한다. 기존 saved 건은 정기 실행이 다시 다운로드하지 않는다.
- 첫 ZIP 저장과 DB 커밋 사이에 중단되면 같은 기간으로 수집을 재실행한다. 로컬 파일을 재검증해 사용한다. 변경 파일처럼 이미 saved인 건은 DB의 현재 경로와 해시, 디스크의 미등록 파일 및 원래 작업 모드를 확인한다. 최신 파일을 확인한 뒤 원래 처리 모드를 지정해 복구한다. 아래 명령은 과거 공시 예시다. 실시간 공시는 REALTIME을 지정한다. 이미 등록된 해시로 복구하면 최신 버전과 이벤트는 유지된다. DART_API_KEY는 복구에 필요 없다.

```sh
.venv/bin/python -m disclosure.documents --recover "$FILING_ID" "$SHA256" --recovery-mode BACKFILL
```

공시 file_path의 data/dart/는 뷰 입력 생성 시 한 번만 제거한다. AI의 DART_ARCHIVE_ROOT에 수집기의 data/dart를 읽기 전용으로 마운트하고 파일 읽기 권한을 확인한다. 백업 시 이전 ZIP도 포함한다.

## 누락·손상된 경로의 복구

다운로드는 검증된 바이트만 반환한다. 저장 시 접수번호 행을 잠그고 과거 스냅샷과 현재 원문에 기록된 파일명을 먼저 확인한다. 파일이 없어도 다른 해시가 그 경로를 차지할 수 없다. 최초 저장 중단으로 해시 경로만 남았다면 해당 해시로 복구한다.

이전 원문이 없으면 해당 버전의 크기와 해시가 일치하는 백업으로 원래 경로를 복원한다. 같은 경로에 손상된 파일이 있으면 자동 교체하지 않는다. 먼저 격리한 뒤 복원하고 모든 버전의 크기·해시·XML·CRC를 다시 검증한다. 새 버전으로 이전 파일을 채우지 않는다. 실제로 다시 수집한 변경본은 새 버전이 될 수 있으므로 과거 ZIP 복원에는 위 복구 명령을 사용한다.

```sh
TEST_PIPELINE=1 python -m unittest tests.test_archive_history tests.test_dart_outbox
```
