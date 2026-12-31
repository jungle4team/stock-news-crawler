# 원문 버전별 확보 시각과 발행 시각의 근거

같은 기사를 09시 01분에 수집하고 수정본을 11시 03분에 받았다면 10시 기준 분석에는 첫 버전만 쓴다. 두 버전의 기사 발행 시각은 같을 수 있다. 수집기가 당시 알고 있던 내용을 확인할 때는 `pipeline.snapshots`의 버전별 `collected_at`을 기준으로 삼는다.

## 각 시각의 의미

| 필드 | 기록 시점과 주의점 |
|---|---|
| `input.published_at` | 원문에 표시된 발행 시각 또는 기존 수집기의 대체값. 공시 접수일만 있다면 발행 시각은 null이다. |
| `published_at_source` | 발행 시각의 근거. `RSS`, `SITEMAP`, `LISTING`(목록), `LISTING_INFERRED_YEAR`(연도 추론), `ARTICLE_META`, `JSON_LD`, `RELATIVE` 등이다. |
| `published_at_precision` | 원문 표기 기준으로 날짜만 있으면 `DAY`, 09시 00분은 `MINUTE`, 09시 00분 00초는 `SECOND`다. 상대 시각을 목록 조회 시각으로 대신하면 `ESTIMATED`다. 원문 표기 단위가 실제 시계의 정확도를 보장하지는 않는다. |
| `collected_at` | 뉴스는 본문 검증을 마친 뒤 저장 단계에서, 공시는 새 ZIP 응답 검증 직후 수집기 시계로 기록한다. 기존 본문이 비어 있었다면 본문을 확보한 시각이다. |
| `snapshot_created_at` | PostgreSQL이 버전 행을 삽입할 때의 시각이다. 커밋 완료 시각과 차이가 날 수 있다. |
| `outbox.created_at`과 이벤트의 `occurred_at` | 해당 원문 버전의 발행 작업 등록 시각이다. 초기 백필에서는 원문 확보보다 늦을 수 있다. |
| `outbox.published_at` | 발행기가 Kafka 응답을 확인하고 완료를 기록한 시각이다. |

- `news/publication.py`가 시각 문자열을 정규화하기 전 표기 단위를 판별한다. 실시간·과거 뉴스는 큐를 거쳐 해당 발행 시각의 출처와 정밀도를 전달한다. 기존 NAVER 기사의 본문만 채울 때는 기존 발행 시각과 근거를 유지한다.
- `schema.sql`의 `article_saved`와 `disclosure/documents.py`가 `pipeline.capture`를 호출한다. 같은 v1 입력을 재저장하면 첫 버전의 시각과 근거를 유지한다. 출처·정밀도만 바뀌어도 새 이벤트는 없다. 발행 시각 값 자체는 기존 v1 입력의 일부다.
- 기존 행의 시각을 마이그레이션 시각으로 채우지 않는다. 초기 백필로 뒤늦게 만든 버전과 [파일 중단 복구](dart-outbox.md)로 읽은 ZIP은 최초 확보 근거가 없으면 `collected_at`이 NULL이다. 새로 삽입한 버전에는 `snapshot_created_at`이 남는다. 과거 기사나 공시의 발행 근거가 없을 때도 해당 열은 NULL이다.
- 이 정보는 수집 DB에 보존한다. [v1 조회 뷰와 이벤트](document-pipeline-v1/README.md)의 계약은 유지한다. 기존 워커의 권한도 그대로 둔다.

## 시점 조회

수집 DB에서 아래 쿼리를 실행할 수 있는 분석 계정으로 조회한다. 예시의 시각은 한국 시간이다.

```sql
PREPARE known_version(text, text, timestamptz) AS
SELECT document_version, collected_at, snapshot_created_at,
       published_at_source, published_at_precision, input
FROM pipeline.snapshots
WHERE source = $1 AND document_id = $2 AND collected_at <= $3
ORDER BY collected_at DESC, document_version DESC
LIMIT 1;

EXECUTE known_version('PUBLISHER', '1', '2026-12-30 10:00:00+09');
```

시각이 확인된 버전 중 기준 시각까지 가장 최근에 확보한 한 건을 반환한다. NULL은 제외되며 결과가 없을 때 최신 버전을 대신 사용하지 않는다. 실제 외부 공개 시각이나 당시 DB에 커밋되어 있던 상태를 복원하는 용도로는 한계가 있다. 지연 분석을 할 때는 수집기와 DB의 시계 동기화도 확인한다.

## 적용과 검증

[격리 테스트 환경](outbox.md)을 준비한다. 테스트는 임시 PostgreSQL과 합성 입력을 사용하며 외부 API 키가 필요 없다.

```sh
TEST_PIPELINE=1 .venv/bin/python -m unittest -v tests.test_version_times
TEST_PIPELINE=1 .venv/bin/python -m unittest
```

스키마를 적용해 볼 때는 비어 있거나 테스트용으로 준비한 격리 DB만 지정한다. 구버전 초기 백필은 전체 열을 읽으므로 스키마 변경과 동시에 실행하지 않는다. SQL 네 개를 순서대로 한 트랜잭션에 적용한 뒤 새 수집기·백필 코드를 사용한다. SQL은 재적용할 수 있다.

이 스키마를 적용한 뒤에는 이전 버전의 `schema.sql`을 다시 적용할 수 없다(`each UNION query must have the same number of columns`). 이전 뷰의 `SELECT *`가 원인이며 이번 변경에서는 다루지 않는다. 코드를 되돌려도 스키마는 그대로 둔다.

```sh
: "${NEWS_DATABASE_URL:?set isolated DB}"
psql -X -1 -v ON_ERROR_STOP=1 "$NEWS_DATABASE_URL" \
  -f schema.sql -f history.sql -f disclosure/schema.sql -f disclosure/documents.sql
```

공시의 실제 공개 시각 수집은 [#24](https://github.com/jungle4team/stock-news-crawler/issues/24), 원문 변경 감지는 [#25](https://github.com/jungle4team/stock-news-crawler/issues/25), ZIP 저장소와 S3 연동은 [#26](https://github.com/jungle4team/stock-news-crawler/issues/26)에서 다룬다.
