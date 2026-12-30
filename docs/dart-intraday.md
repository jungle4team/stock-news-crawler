# 공시 당일 조회와 새벽 대조

격리 DB에 `schema.sql`, `disclosure/schema.sql`, `disclosure/documents.sql`을 적용한다. `NEWS_DATABASE_URL`과 `DART_API_KEY`가 필요하다. [OpenDART 공시검색](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019001)의 당일 목록을 최신순 100건 단위로 읽는다. 수집기는 Kafka 연결을 열지 않는다.

```sh
# 키 없이 모의 API와 합성 ZIP, 임시 PostgreSQL로 확인
TEST_PIPELINE=1 python -B -m unittest tests.test_intraday tests.test_daily tests.test_dart_outbox
# 실제 실행 예시. 두 명령은 각각 1회 실행과 상시 실행이다.
python -m disclosure.intraday --once
python -m disclosure.intraday --interval 180 --limit 200
```

- 매 회차 한국 시간 당일을 다시 계산한다. 기본 대기는 종료 후 300초이며 `DART_POLL_SECONDS` 또는 `--interval`로 최소 60초부터 지정한다. `--limit`은 회차별 ZIP 건수다. 처리 시간과 제공처 반영 지연이 있어 이 간격이 지연 상한은 아니다.
- 페이지마다 접수번호를 중복 제거해 목록과 REALTIME 예약을 함께 커밋한다. 정정공시의 새 접수번호는 별건이다. 처음 본 페이지 수까지만 읽고, 변동으로 놓친 건은 다음 회차 첫 페이지부터 다시 확인한다. 실패·중단 시 이미 커밋한 페이지가 남는다. 당일 조회는 `crawl_progress`를 채우지 않는다. 공시 공개 시각 미상은 NULL이다.
- 실시간 예약은 자정을 넘어도 처리한다. 013/014는 당일 반복 조회에서 재시도하고, 새벽 대조에서 다시 요청해도 자료가 없으면 missing으로 남긴다. 검증 성공 시에만 ZIP·버전·이벤트를 저장한다. 기존 예약은 덮어쓰지 않는다.
- 01:10 배치는 전날의 전체 목록을 다시 검증한다. 이전의 완료 기록이 있어도 전날은 대조한다. 새벽에 처음 발견한 누락분은 BACKFILL이다. 과거·실시간 작업은 각각 하나씩 실행할 수 있다. 같은 접수번호를 다른 실행이 처리 중이면 건너뛰고 다음 회차에 재확인한다.

## 호출 한도와 관측

모든 CLI의 목록·ZIP·재시도 요청마다 HTTP 직전 `disclosure.api_usage`를 자동 커밋한다. DB 하나에서 같은 키를 쓴다는 가정이다. 외부 도구의 호출량은 모른다. `DART_DAILY_CALLS` 기본 18,000과 `DART_LIVE_RESERVE` 기본 10,000은 이 서비스의 설정값이다. 실제 계정 한도에 맞춰 모든 프로세스에 동일하게 지정한다. 과거 작업은 최대 8,000번, 당일 작업은 전체 잔여 범위에서 호출한다. 실패와 중단도 호출 수에 포함한다.

020 수신 시 같은 DB의 당일 호출을 막는다. 한도 초과 시 상시 작업은 다음 간격에 재확인하고 다음 한국 날짜에 재개한다. 과거 작업은 다음 새벽에 재개한다. 새벽 배치가 끝나지 않은 경우 수동 실행 전 당일 처리 표시와 호출 수를 확인한다. HTTP 429·연속 다운로드 실패 시 반복 조회는 다음 간격까지 대기한다. 기동 시 수집 지연과 잔여 호출 수를 함께 확인한다.

```sql
SELECT day, calls, historical, calls-historical AS live, blocked
FROM disclosure.api_usage ORDER BY day DESC LIMIT 7;

SELECT o.processing_mode, count(*),
       max(o.created_at-f.first_seen_at) AS longest_to_outbox
FROM disclosure.filings f JOIN pipeline.outbox o
  ON o.source=f.source AND o.document_id=f.filing_id AND o.document_version=1
WHERE f.source='DART' AND f.first_seen_at >= now()-interval '1 day'
GROUP BY o.processing_mode;
```

합성 2페이지에서 중복을 제외한 원공시와 정정공시 각 1건의 호출은 목록 2회와 ZIP 2회다. 테스트 로그의 시간은 모의 응답을 사용하고 대기를 생략한 로컬 측정치다. 원천 공개부터의 지연과 Kafka 전송 시간은 포함하지 않는다.
