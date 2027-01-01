# 거시지표를 다시 대조하고 과거 값 조회하기

[crawler #2](https://github.com/jungle4team/stock-news-crawler/issues/2) · [8종 지표의 출처](../README.md#거시경제-지표-8종의-과거-10년-수집)

**기준일이 1월 1일인 월별 지표를 2월에 처음 수집하고 3월에 정정을 확인했다면** 2월 수집 후부터 3월 정정 확인 직전까지는 이전 값을 보여 준다. 3월에 처음 수집했다면 2월의 값은 복원할 수 없다. `macro.indicator_as_of`는 이 차이를 `status`로 반환한다.

## 1. 외부 원천 없이 재현하기

저장소 루트에서 Python 3.11 이상과 [프로젝트 의존성](../requirements.txt)을 사용한다. 아래 검증 명령은 `NEWS_DATABASE_URL`을 읽지 않는다. 뉴스·공시 Outbox, Kafka, LaunchAgent와도 연결하지 않는다.

```sh
# 가상환경이 없을 때만 준비한다.
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt

# 로컬 Docker 엔진과 이미 내려받은 postgres:17 이미지 사용
TEST_MACRO_PG=docker .venv/bin/python -m unittest -v \
  tests.test_macro tests.test_macro_incremental tests.test_releases \
  tests.test_macro_rules tests.test_macro_reconcile tests.test_macro_postgres
```

- `TEST_MACRO_PG=docker`는 매번 임시 컨테이너를 만들고 루프백의 임의 포트에만 연결한다. 테스트에서 생성한 클러스터 이름을 확인한 뒤 합성 데이터를 넣는다. 데이터 디렉터리는 메모리에 두고 종료 시 컨테이너를 정리한다.
- `TEST_MACRO_PG=1`은 PATH의 `initdb`와 `pg_ctl`로 임시 디렉터리와 전용 Unix 소켓을 사용한다. macOS에서 공유 메모리 슬롯 부족으로 초기화에 실패하면 Docker 방식을 사용할 수 있다. 변수를 생략하면 PostgreSQL 시험은 건너뛴다.
- [DB 테스트](../tests/test_macro_postgres.py)는 10년치 합성 입력의 전체 검증·반복 적재, 증분과 재대조 CLI, 시차, 상한 수정, 결측과 0, 구버전 행, 시각 보완, 여러 번의 수정 경계, 이력 삽입 직후 예외와 롤백을 확인한다. HTTP와 보고서 입력은 합성 자료를 쓰며 공식 사이트의 현재 형식이나 실데이터 정합성은 별도 확인이 필요하다.

## 2. 적재 경로 선택

아래 명령은 **지정한 PostgreSQL에 쓰는 실제 실행 예시**다. 전체·증분·재대조는 외부 원천에 요청한다. 기존 DB에는 새 증분 실행본을 사용하기 전에 [macro/schema.sql](../macro/schema.sql)을 한 번 적용한다. `NEWS_DATABASE_URL`은 전용 대상 DB로 설정한다. 생략하면 기존 연결 코드가 로컬 `stock`을 사용한다.

```sh
psql -X -1 -v ON_ERROR_STOP=1 "${NEWS_DATABASE_URL:?전용 DB 주소 필요}" -f macro/schema.sql

# 용도에 맞는 명령을 선택한다.
.venv/bin/python -m macro --as-of 2026-12-28
.venv/bin/python -m macro.incremental
.venv/bin/python -m macro.reconcile --code US_CPI --start 2026-01-01 --end 2026-04-01
.venv/bin/python -m macro.reconcile --code USD_KRW --start 2026-01-02 --end 2026-01-10
.venv/bin/python -m macro.releases
```

| 경로 | 읽는 범위와 저장 규칙 |
| --- | --- |
| [전체](../macro/__main__.py) | 종료일 제외 10년, 직전 120개월. 8종의 범위·중복을 검증한 뒤 스키마와 현재값·이력을 한 번에 반영한다. `--as-of`는 기준일 범위를 정한다. 과거 발표본은 별도 보관이 필요하다. |
| [증분](../macro/incremental.py) | 지표별 마지막 기준일 이후를 원천 현지 달력으로 조회한다. 동일 키는 건너뛴다. 확인된 발표 시각 전에는 결측 표시가 와도 그 기간을 저장하지 않는다. 한 출처의 실패는 다른 지표의 저장을 막지 않는다. |
| [재대조](../macro/reconcile.py) | 한 지표의 `[start, end)`를 다시 읽는다. 월별 경계는 양쪽 모두 1일, 종료일은 출처 달력의 오늘까지다. 해당 지표의 마지막 저장일까지만 비교하며 과거 빈 날짜에 원천 값이 있으면 추가한다. |
| [발표 시각 보완](../macro/releases.py) | 검증된 CSV로 빈 `released_at`만 보완한다. 관측값, 수집 시각과 이력은 유지한다. |

재대조는 수동 명령이다. 증분으로 저장한 BLS 결측에 나중에 수치가 나오면 그 달을 포함해 재대조한다. 전체·증분·재대조 모두 원천 조회 전부터 저장 완료까지 같은 PostgreSQL 세션 잠금을 잡는다. 다른 수집이 진행 중이면 전체·재대조는 오류로 종료하고 증분은 해당 회차를 건너뛴다. 이 방식으로 먼저 시작한 전체 적재가 뒤늦게 수정치를 덮어쓰는 상황을 막는다. HTTP 요청 중에는 DB 트랜잭션을 열어 두지 않는다. 기존 키가 응답에서 빠지거나 중복되면 해당 구간의 쓰기를 취소한다. 반도체 수출은 ‘수출입 동향’과 ‘수출입동향’ 두 검색 결과에서 대상 월을 포함하는 최신 보고서의 표를 찾아 대조한다. 저장된 `report_date`보다 오래된 보고서는 건너뛴다.

금리는 결정일부터 매일 같은 수치를 채우므로 원천에서 결정일 하나가 빠져도 일별 행 수는 같을 수 있다. 결정일이 중복되거나 기존 기록보다 앞선 결정으로 되돌아가면 적재를 중단한다. 이런 경우에는 원천의 결정일 목록을 먼저 확인한다. 같은 결정일의 수치 정정은 정상 반영한다.

## 3. 값이 바뀌었는지 판정하기

[원천 파서](../macro/sources.py) → [공통 검증](../macro/rules.py) → [저장](../macro/storage.py) 순서다. 기본 키는 `(indicator_code, reference_date)`다. 파서가 만든 단위와 주기를 코드별 규칙과 비교한다. 기존 키의 주기·단위·기록된 시간대가 다르면 저장을 중단한다. 단위 자동 환산은 하지 않는다. 원천이 단위를 별도 필드로 주지 않는 경우, 파서가 지정한 단위와 실제 원문 표기가 일치하는지는 원문 확인이 필요하다.

| 지표 코드 | 주기 | 단위 | 기준 달력 `source_timezone` |
| --- | --- | --- | --- |
| KR_BASE_RATE | D | % | Asia/Seoul |
| US_POLICY_RATE | D | % (하한·상한) | America/New_York |
| USD_KRW | D | KRW/USD | America/New_York |
| US_TREASURY_10Y | D | % | America/New_York |
| WTI_SPOT | D | USD/barrel | America/Chicago (쿠싱 현지) |
| US_CPI | M | 1982-84=100 | America/New_York |
| US_UNEMPLOYMENT | M | % | America/New_York |
| KR_CHIP_EXPORTS | M | USD million | Asia/Seoul |

- `reference_date`는 원천의 관측일 또는 기준월 1일이다. `date` 그대로 보관한다. 미국 발표를 서울 시각으로 표시해 날짜가 바뀌어도 이 키는 유지한다. 마이그레이션 전 행의 시간대는 재대조 전까지 비어 있을 수 있다.
- `released_at`은 해당 월 또는 금리 결정의 공식 공개 시각이다. [발표 근거](../macro/release_events.csv)의 현지 UTC 오프셋은 일광절약시간까지 확인한다. 증분 수집은 [공식 발표문](../macro/publication.py)도 확인한다. 미확인 시각, 시장 관측값별 미확인 공개 시각과 미공표 자료는 `NULL`이다. 보고서 등록일 `report_date`나 수집 시각으로 채우지 않는다.
- `collected_at`은 현재 수치가 DB에 들어온 시각이다. 동일 값의 재수집·출처 변경·발표 시각 보완 때 유지한다. `superseded_at`은 직전 값을 대체할 변경을 DB에서 확인해 이력을 기록한 시각이다. 세 시각 열은 모두 `timestamptz`다. 원천에서 정정을 공개한 시각과 DB 커밋 시각은 별도 추적하지 않는다.
- BLS가 명시한 `-`는 `unavailable`과 `NULL`로, 실제 0은 숫자 0으로 저장한다. 일반 관측은 `observed`, 한·미 정책금리는 `in_effect`와 적용 시작일 `effective_from`을 사용한다. 금리 하한이 0이어도 효력이 유지된다. 시장 휴일의 빈 칸은 행을 만들지 않는다.

전체·재대조는 임시 테이블에서 `(actual_value, upper_value)`를 `IS DISTINCT FROM`으로 비교한다. 상한만 바뀌거나 명시적 결측이 0으로 바뀐 경우도 포함한다. 변경된 키의 이전 행 전체를 `macro.indicator_revisions.prior_row`에 넣고 `macro.economic_indicators`를 갱신한다. 한 트랜잭션이므로 갱신 실패 시 이력도 취소된다. 같은 수치의 발표 시각·URL·보고서만 바뀌면 수정 건수는 0이다. 다른 금리 결정으로 바뀌면 이전 결정의 발표 시각을 이어 쓰지 않는다.

## 4. 수정 전후의 값 조회

첫 예시는 합성 시각을 지정한다. 해당 키가 없거나 그때까지 수집한 값이 없으면 `unrecoverable`과 빈 수치를 반환한다.

```sql
SELECT * FROM macro.indicator_as_of(
    'US_CPI', DATE '2001-01-01', TIMESTAMPTZ '2001-02-15 09:00:00+09'
);
```

다음 쿼리는 DB에 남은 마지막 수정 한 건을 골라 확인 시각 직전과 그 시각의 값을 두 행으로 비교한다. 이력이 없는 DB에서는 결과가 0행이다.

```sql
WITH change AS (
    SELECT indicator_code, reference_date, superseded_at
    FROM macro.indicator_revisions
    ORDER BY superseded_at DESC, indicator_code, reference_date
    LIMIT 1
)
SELECT c.indicator_code, c.reference_date, c.superseded_at, t.cutoff,
       v.status, v.actual_value, v.upper_value, v.unit, v.collected_at, v.released_at
FROM change c
CROSS JOIN LATERAL (VALUES
    (c.superseded_at - interval '1 microsecond'),
    (c.superseded_at)
) AS t(cutoff)
CROSS JOIN LATERAL macro.indicator_as_of(c.indicator_code, c.reference_date, t.cutoff) v
ORDER BY t.cutoff;
```

조회 시각보다 **엄격히 뒤에** 처음 교체된 이전 행을 선택한다. 이후 교체가 없으면 현재 행을 확인한다. 수집 전이거나 확인된 공개 시각 전이면 값을 숨긴다. 공개 시각이 비어 있어도 수집 이후의 관측값은 조회할 수 있다. `unavailable`은 그때 결측을 확인했다는 뜻이고, `unrecoverable`은 그때의 기록을 확보하지 못했다는 뜻이다.

**복원 범위**　수집기가 직접 확인하고 보관한 수치만 복원한다. 최초 수집 이전 발표본, 두 실행 사이에 여러 번 바뀌고 사라진 값, 원천에 남지 않은 정정 시각은 추정할 수 없다. 시각·URL만 고친 이력은 따로 쌓지 않으므로 당시 메타데이터 화면 전체를 재현할 수는 없다. 구버전이 남긴 메타데이터 변경 이력도 그대로 보존한다.
