# 공시 ZIP 저장과 중단 복구

[뉴스와 공통 스키마](outbox.md)의 테스트 환경을 준비한다. 아래 SQL은 비어 있는 실습 DB에서 초기화 순서를 확인하는 용도다. 테스트는 별도의 임시 PostgreSQL과 합성 ZIP을 사용한다.

```sh
: "${NEWS_DATABASE_URL:?set isolated DB}"
psql -X -1 -v ON_ERROR_STOP=1 "$NEWS_DATABASE_URL" -f schema.sql -f disclosure/schema.sql -f disclosure/documents.sql
TEST_PIPELINE=1 .venv/bin/python -m unittest -v tests.test_dart_outbox
```

## 파일과 DB 대조

- 공시 목록은 이벤트를 만들지 않는다. 현재 기간 소급 수집은 BACKFILL이다. disclosure.documents.save는 접수번호 XML과 CRC를 검사하고 새 파일을 원자적으로 연결한다. saved 메타데이터와 실제 파일의 크기·SHA-256·CRC를 대조한 뒤 버전과 Outbox를 같은 트랜잭션에서 커밋한다. 같은 접수번호에 새 바이트가 주어지면 접수번호.해시.zip에 보존한다. 기존 saved 건은 정기 실행이 다시 다운로드하지 않는다.
- 첫 ZIP 저장과 DB 커밋 사이에 중단되면 같은 기간으로 수집을 재실행한다. 로컬 파일을 재검증해 사용한다. 변경 파일처럼 이미 saved인 건은 DB의 현재 경로와 해시, 디스크의 미등록 파일 및 원래 작업 모드를 확인한다. 최신 파일을 확인한 뒤 아래처럼 명시적으로 복구한다. 과거 파일을 지정하면 그 입력이 새 버전이 될 수 있다. DART_API_KEY는 복구에 필요 없다.

```sh
.venv/bin/python -m disclosure.documents --recover "$FILING_ID" "$SHA256" --recovery-mode BACKFILL
```

공시 file_path의 data/dart/는 뷰 입력 생성 시 한 번만 제거한다. AI의 DART_ARCHIVE_ROOT에 수집기의 data/dart를 읽기 전용으로 마운트하고 파일 읽기 권한을 확인한다. 백업 시 이전 ZIP도 포함한다.
