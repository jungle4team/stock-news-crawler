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

## 재시도 순서와 완료 판정

- 미요청 건은 상장 시장(Y·K·N)을 우선하고 접수일·접수번호 내림차순으로 먼저 처리한다. 재시도는 마지막 확인 시각이 오래된 순이다. 재시도 대상이 있으면 신규가 밀려도 한 자리를 확보하고, 신규 처리 후 남은 자리도 재시도에 쓴다. `--limit=1`에서 두 종류가 경합하면 직전 처리 종류와 반대로 선택한다. 이력은 `api_usage.last_live_retry`에 남기며 이력이 없으면 신규부터 시작한다.
- ZIP 응답 013/014는 연속 장애 횟수를 0으로 돌린다. 처음에는 다음 회차부터 다시 요청하고(`not_ready`), 두 번 연속 원문이 없으면 마지막 확인 후 30분을 기다린다(`not_ready_wait`). 자정 직전 접수분도 다음 날 확인할 수 있도록 **접수일과 다음 날(KST)**까지만 실시간 재요청한다. 네트워크·5xx·ZIP 검증 오류에는 이 기한을 적용하지 않는다. 실제 장애 5건 연속 발생 시 회차를 중단한다.
- 매일 70건씩 계속 원문이 없다면 당일 최초 요청 포함 최대 49회, 전날 이미 요청한 건은 최대 48회로 하루 ZIP 요청은 70 × (49 + 48) = 6,790회 이하다. 전날 미요청분까지 오늘 처음 요청하면 두 집단 합계 최대 70 × 2 × 49 = 6,860회다. 목록·실제 장애·그 이전 미요청분의 최초 요청·일일 작업 호출은 별도다.
- 접수일 이틀 뒤부터 원문 대기 건은 `retry`와 REALTIME 예약을 유지한 채 일일·수동 소급에 맡긴다. 이 작업들은 접수일 다음 날부터도 실시간 대기 간격과 무관하게 처리할 수 있다. 실제로 선택돼 ZIP을 받으면 REALTIME으로 저장하고 013/014가 다시 오면 missing으로 확정한다. 일일 작업은 미요청 건 우선이며 최대 8,000건과 호출 예산의 제약이 있어 초기 백필이 밀리면 확정도 늦어질 수 있다.
- 전체 목록의 모든 접수번호가 해당 날짜 DB에 있는지 검증한다. 목록에서 사라진 공시와 기존 문서·버전·이벤트는 보존한다. `crawl_progress.total_count`에는 보존분을 포함한 날짜별 DB 행 수를 기록한다. 일일·수동 수집 모두 이 수와 현재 DB 건수가 같으면 완료로 판단하며 일일 수집은 전날을 다시 대조한다.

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
