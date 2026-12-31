# 공시 ZIP 저장소 선택과 이관

기본 `DART_ARCHIVE_STORAGE=local`은 프로젝트의 `data/dart/`를 사용한다. `s3`는 `requirements-s3.txt`를 추가 설치하고 `DART_S3_BUCKET`, 선택적 `DART_S3_PREFIX`, SDK 리전 `AWS_DEFAULT_REGION`과 실행 역할을 지정한다. 접두어 예시는 `crawler/dart`다. 설정 오류·인증 실패 시 다른 저장소로 전환하지 않는다. DB에는 버킷이나 자격 증명을 넣지 않는다.

| 대상 | 읽을 값 |
| --- | --- |
| DB의 file_path | `data/dart/2026-12-28/20261228000001.zip` |
| 원문 조회 뷰의 archive.relative_path | `2026-12-28/20261228000001.zip` |
| S3 객체 키 예시 | `crawler/dart/2026-12-28/20261228000001.zip` |

AI 워커는 정확한 원문 키 세 열로 `pipeline.document_versions`를 조회한 뒤 입력의 상대 경로를 그대로 접두어에 붙인다. 수정본의 해시 파일명을 임의로 재구성하지 않는다. AI 워커에는 비공개 버킷의 해당 접두어에 대한 읽기 권한만 부여한다.

수집기·백필·이관 명령(대조·복사·복원)의 실행 역할에는 해당 접두어의 객체 읽기 권한(`s3:GetObject`)과 **해당 버킷의 `s3:ListBucket` 권한이 필수**다. 수집기와 S3로 복사하는 이관 명령에는 조건부 쓰기 권한(`s3:PutObject`)도 부여한다.

[AWS GetObject 문서](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)에 따르면 `s3:ListBucket`이 없으면 존재하지 않는 키를 읽을 때 404 대신 403 Access Denied가 반환된다. 크롤러는 403을 접근 장애(`StorageUnavailable`)로 처리한다. 이 경우 수집기는 신규 원문을 확인하다가 OpenDART 호출 전에 중단되고, 백필과 이관 대조도 누락된 객체를 읽는 순간 중단된다. 삭제·공개 권한은 필요 없다. [S3 조건부 쓰기](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)를 버킷 정책으로도 강제하고 공개 접근을 차단한다.

1. `disclosure.documents.save`가 접수번호 행 잠금 안에서 이전 버전의 키를 대조하고 SHA-256 체크섬과 `IfNoneMatch='*'`로 저장한다. 412는 기존 바이트를 대조하고 409·전송 실패는 중단한다. 조건부 쓰기와 재조회 동안 한 접수번호의 잠금이 유지된다.
2. 원격에서도 크기·해시·XML·CRC를 확인한 뒤 saved 상태와 스냅샷·Outbox를 커밋한다. 실패 시 같은 모드로 재시도한다. 업로드만 남은 경우 [복구 명령](dart-outbox.md)에 원래 SHA-256을 지정한다. 중단 후 재사용한 ZIP에 수집 시각을 추정하지 않는다.
3. [초기 백필](initial-backfill.md)도 같은 저장소를 읽는다. 누락·손상은 제외하고 접근 실패는 실행을 중단한다. 이미 커밋된 행은 재시작 시 중복 등록되지 않는다.

## 이관과 되돌리기

`NEWS_DATABASE_URL`과 대상 S3 설정을 명시한다. 구버전 워커가 로컬 파일만 읽는 동안에는 로컬 모드를 유지한다. 이 저장소는 워커 배포를 수행하지 않는다.

1. 쓰기와 백필을 일시 중지할 배포 창을 정하고 DB·로컬 원본을 백업한다. 미등록 파일은 중단 당시 해시와 대조해 먼저 복구한다. 이관 명령은 DB에 등록된 전 버전과 아직 버전이 없는 saved 원문만 순회한다.
2. `python -m pipeline.archive_copy --copy`로 양쪽의 동일 키를 대조하고 없는 객체만 복사한다. 이후 `python -m pipeline.archive_copy`로 재검증한다. 완료 건수와 원래 목록 건수를 비교한다. 실패하면 기존 설정을 유지하고 문제 파일만 복원한 뒤 재실행한다. 이관 중 읽기 전용 DB 트랜잭션이 유지된다.
3. 워커의 S3 읽기 및 과거 버전 검증을 먼저 확인한 뒤 수집기·백필 설정을 함께 전환한다. 로컬 백업을 유지한다.
4. 되돌릴 때는 쓰기를 멈추고 `python -m pipeline.archive_copy --restore --copy`로 전환 이후 신규 버전까지 로컬에 복원한다. `--restore`만 주고 다시 대조한 뒤 워커와 수집기를 로컬 모드로 되돌린다. DB 경로는 그대로다.

## 오프라인 검증

```sh
python -m pip install -r requirements-pipeline-test.txt -r requirements-s3.txt
TEST_PIPELINE=1 TEST_S3=1 python -B -m unittest tests.test_s3_archives tests.test_archive_history tests.test_initial_backfill
```

테스트는 임시 PostgreSQL, 메모리 객체 저장소와 SDK Stubber를 사용한다. 실제 AWS 자격 증명·버킷은 필요 없다.
