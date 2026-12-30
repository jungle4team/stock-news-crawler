# AI 워커 완료 키와 원문 버전 대조

[뉴스 원문](outbox.md)과 [공시 ZIP](dart-outbox.md)의 스키마 및 동시 저장을 먼저 적용한다. 테스트는 합성 완료 목록과 격리 PostgreSQL을 사용한다.

```sh
.venv/bin/python -m pip install -r requirements-pipeline-test.txt
TEST_PIPELINE=1 .venv/bin/python -m unittest -v tests.test_initial_backfill
```

실제 등록에는 수집 DB의 NEWS_DATABASE_URL과 내보낸 파일 경로 COMPLETED_CSV가 필요하다. 여기서는 Outbox에 등록만 한다. Kafka 전송은 별도 발행기가 담당한다.

## 초기 백필

신규 동시 저장을 먼저 가동한다. AI 워커에서 정규화 저장이 완료된 키의 전체 목록을 UTF-8 CSV로 제공받는다. AI 담당자는 정제 DB에서 다음과 같이 내보낼 수 있다.

```sql
COPY (SELECT DISTINCT source, document_id, document_version
      FROM normalized_documents) TO STDOUT WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
```

헤더는 source,document_id,document_version이다. 문서 ID의 앞자리 0을 보존한다. 완료 목록의 범위와 시점을 확인할 수 없으면 등록을 보류한다. 빈 목록은 AI 정제 DB의 완료 건수가 실제 0인 경우에만 사용한다. 완료 건은 매번 최신 전체 목록에 포함해야 한다.

```sh
.venv/bin/python -m pipeline.backfill --completed "$COMPLETED_CSV"
```

`reconcile`은 읽기 연결에서 `completed_keys`로 완료 CSV 전체를 검증하고 `REPEATABLE READ` 스냅샷으로 시작 시점의 후보를 확정한다. 읽기 트랜잭션을 커밋하면 PostgreSQL이 `WITH HOLD` 커서의 결과를 보관하고 원본 테이블 잠금을 해제한다. 후보에 본문도 포함되므로 DB 서버에 임시 파일을 위한 여유 공간이 필요할 수 있다.

목록 확정 중 `temp_file_limit` 초과 등으로 커밋이 실패하면 한 건도 등록하지 않고 PostgreSQL 오류를 출력한 뒤 0이 아닌 종료 코드로 끝난다. 원인을 해결하고 다시 실행하면 새 실행의 시작 시점에 후보를 다시 확정한다.

커서에서 후보를 나눠 읽으며 공시 ZIP을 검증하고 다른 연결로 문서마다 커밋한다. 이 단계에서 수집기를 시작해도 백필이 끝날 때까지 기다리지 않는다. 기존 원문 행은 그대로 두고 필요한 버전 스냅샷을 만든다. 손상·누락 파일은 제외하며 invalid archives 건수로 확인한다. 완료 키와 등록 이력이 모두 없는 경우에만 BACKFILL로 등록한다. collection_mode는 NULL을 포함해 유지한다. 중단 후 같은 방식으로 재실행할 수 있다. 동시 등록 시 모드를 제외한 고유 키가 최초 이벤트를 보존한다.

일일 수집에서 이미 REALTIME으로 등록한 공시는 발행 대기 중이어도 제외한다. 기존 실시간 공시 중 등록·완료 이력이 모두 없는 버전은 `collection_mode=REALTIME`을 유지한 채 `processing_mode=BACKFILL`로 한 번만 등록한다. 다운로드 대기 표시만 있고 검증된 원문이 없는 공시는 대상에서 제외한다.

[ZIP 저장소](dart-storage.md)는 수집기와 동일하게 설정한다. S3 접근 오류로 중단되면 권한과 연결을 확인하고 동일 기준의 완료 키 목록으로 재실행한다.
