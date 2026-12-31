# 크롤러 전용 GitHub Actions

적용 범위는 `jungle4team/stock-news-crawler` 한 곳이다. 백엔드·AI·인프라 저장소의 변경은 이 워크플로를 실행하지 않는다. 사용자 DB와 크롤링 대상은 CI에서 사용하지 않는다.

```text
PR 또는 main → Crawler CI → 격리 테스트 → 이미지 1회 빌드 → 복원 2회 검증
                               main 성공 시 GitHub에 이미지와 초기 설치 파일 보관
                                          ↓
                        Crawler CD 수동 실행 → 최신 main과 산출물 확인
                                          ├─ verify  → 검증 종료
                                          ├─ publish → OIDC → ECR 등록
                                          └─ deploy  → OIDC → ECR 등록 → SSM → EC2
```

## 수정할 때마다 일어나는 일

1. [Crawler CI](../../.github/workflows/crawler-ci.yml)가 main 대상 PR을 열거나 갱신할 때 실행된다. `test.sh`는 Docker 내부에서 PostgreSQL 17을 따로 띄워 뉴스·공시·거시지표·Outbox와 복구 테스트를 실행한다. 수집기 테스트 실행 중 외부 네트워크를 끈다. 브라우저가 필요한 테스트는 기본 경로에서 제외한다. `requirements-s3.txt`가 병합되면 S3 모의 테스트도 켠다.
2. 테스트를 통과하면 합성 데이터로 구버전 DB와 ZIP을 복원한다. 새로 적재한 뉴스·공시의 중복 처리, 계측, 미발행 Outbox와 호출량 재복원을 확인한다. 실데이터·키를 보관하지 않는다.
3. `main`에 반영된 커밋도 CI를 거친다. 복원에 사용한 워커 이미지를 `docker image save`로 내보낸다. 성공한 main 실행만 GitHub에 `crawler-커밋SHA-시도번호` 산출물을 14일간 보관한다. 초기 설치용 `release.tar.gz`, 검증된 `worker.tar.gz`, 각 파일의 `.sha256` 두 개가 들어 있다. CI에는 AWS 권한이 필요 없다. 만료되면 해당 main의 CI 전체를 다시 실행한다.
4. [Crawler CD](../../.github/workflows/crawler-cd.yml)는 [수동 실행](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#workflow_dispatch) 전용이다. 기본 브랜치에 병합한 뒤 Actions → Crawler CD → Run workflow에서 `main`을 선택한다. 해당 저장소 최신 main의 성공한 push CI, 커밋, 두 파일의 체크섬을 검증한다. 승인 대기 중 main이나 산출물이 바뀌면 중단한다. 배포는 한 번에 하나씩 진행한다.

| 모드 | 동작 | 용도 |
| --- | --- | --- |
| `verify` 기본값 | AWS 인증 없이 산출물 검증 | 설정 전 확인 |
| `publish` | 검증된 이미지 로드, ECR 등록, 실행 요약에 `저장소URI@sha256:…` 출력 | EC2가 준비되기 전 첫 이미지 발행 |
| `deploy` | ECR 등록 후 SSM을 통해 EC2 워커 교체 및 결과 확인 | 초기 복원 검증을 마친 서버 업데이트 |

두 AWS 모드 모두 [send.sh](send.sh)가 CI 이미지의 커밋과 초기 설치 파일 체크섬을 확인한 후 `<commit>-<run_id>-<run_attempt>` 태그로 푸시한다. 서버는 [ECR이 반환한 이미지 다이제스트](https://docs.docker.com/reference/cli/docker/image/pull/#pull-an-image-by-digest-immutable-identifier)로 정확한 버전을 받는다. 이 값은 전송용 tar 파일의 체크섬과 용도가 다르다. CD와 EC2에서는 이미지를 다시 빌드하지 않는다.

## 로컬에서 재현

Bash, Git 전체 이력, Python 3.9 이상, Docker와 Compose 플러그인을 사용한다. 공개 이미지와 Python 의존성을 처음 받는 동안 인터넷 연결이 필요하다. GitHub 토큰과 AWS 권한은 필요 없다.

```bash
set -e
python3 -B -m unittest discover -s deploy/ci/tests -v
bash deploy/ci/test.sh
out="$(mktemp -d)/release"
bash deploy/ec2/rehearse.sh "$out"
python3 deploy/ec2/release.py "$out" "$(git rev-parse HEAD)"
```

## 첫 설치와 운영 업데이트

첫 설치 시 `publish`를 먼저 실행한다. [EC2 이전 안내](../ec2/README.md)에 따라 같은 실행의 초기 설치 파일과 ECR 다이제스트로 서버를 준비한다. Mac 수집 중지, 최종 백업·DB 복원, ZIP 검증, 수집기 가동 승인은 운영자가 진행한다. `private/verified`가 생성되고 서버 단독 수집을 확인한 뒤 `deploy`를 사용한다. 구형 설치는 ECR용 호스트 파일과 저장소 설정을 별도 점검 시간에 먼저 적용한다.

### 운영 환경 준비

- GitHub의 [배포 환경](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments) `crawler-production`에서 배포 브랜치를 `main`으로 제한한다. 팀 플랜이 지원하면 승인자를 지정한다. main 보호와 워크플로 변경 리뷰를 적용한다.
- [GitHub OIDC 연동](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)으로 배포 역할을 발급한다. 신뢰 조건에서 audience는 `sts.amazonaws.com`, subject는 해당 저장소의 `crawler-production` 환경으로 한정한다. 조직이 사용하는 실제 subject 형식과 저장소·조직 ID 포함 여부를 확인한다. 장기 AWS 키나 DB·공시 인증키를 Actions에 등록하지 않는다.
- 대상 리전에 비공개 ECR 저장소를 준비하고 [태그 덮어쓰기 방지](https://docs.aws.amazon.com/AmazonECR/latest/userguide/image-tag-mutability.html)를 권장한다. 보존 정책에서 운영 중인 이미지와 복구용 이미지를 유지한다. 배포용 S3 버킷은 필요 없다. 공시 ZIP 보관 설정은 별도로 관리한다.
- 두 역할에 [ECR 로그인](https://docs.aws.amazon.com/AmazonECR/latest/userguide/registry_auth.html)용 `ecr:GetAuthorizationToken`을 리소스 `*`로 허용한다. 아래 이미지 작업은 전용 저장소 ARN에 한정한다.
  - [GitHub 역할의 푸시 권한](https://docs.aws.amazon.com/AmazonECR/latest/userguide/image-push-iam.html)은 `ecr:BatchCheckLayerAvailability`, `ecr:InitiateLayerUpload`, `ecr:UploadLayerPart`, `ecr:CompleteLayerUpload`, `ecr:PutImage`, `ecr:BatchGetImage`다.
  - EC2 인스턴스 역할에는 `ecr:BatchGetImage`, `ecr:GetDownloadUrlForLayer`, `ecr:BatchCheckLayerAvailability`를 허용한다. 인스턴스의 Systems Manager 관리 연결도 설정한다.
- `deploy`에 한해 GitHub 역할에 전용 문서와 지정 EC2 한 대에 대한 `ssm:SendCommand`, 결과 확인용 `ssm:GetCommandInvocation`을 추가한다. 대상에 AWS CLI와 [ENV_VAR 입력을 지원하는 SSM Agent](https://docs.aws.amazon.com/systems-manager/latest/userguide/documents-schemas-features.html)를 설치한다. [명령 문서](JayCrawlerUpdate.yaml)를 같은 리전에 `JayCrawlerUpdate`로 등록하고 이 버전을 기본값으로 지정한다. 입력은 `Revision`과 `ImageDigest` 두 개다. 저장소 주소는 EC2에 고정한다.

| crawler-production 환경 변수 | 값 |
| --- | --- |
| `AWS_REGION` | 대상 리전 |
| `CRAWLER_ROLE_ARN` | OIDC로 맡을 배포 역할 ARN |
| `CRAWLER_ECR_REPOSITORY` | 태그와 프로토콜을 뺀 비공개 저장소 URI. 예시 `123456789012.dkr.ecr.ap-northeast-2.amazonaws.com/stock-news-crawler` |
| `CRAWLER_INSTANCE_ID` | `deploy`에 필요한 수집 서버 한 대의 인스턴스 ID |
| `CRAWLER_CD_ENABLED` | `publish`와 `deploy`를 허용할 때만 `true` |

## 변경과 복구 범위

[update.py](../ec2/update.py)가 `private/ecr-repository`의 저장소와 전달된 다이제스트로 이미지를 받는다. 이미지의 커밋 라벨과 설치된 SQL·호스트 파일의 SHA-256을 대조한다. `send.sh`는 SSM의 상태가 `Success`이고 종료 코드가 0일 때만 배포 성공으로 처리한다.

- 검증 실패 시 기존 이미지 유지. SQL이나 Compose·systemd·이전 스크립트가 달라지면 자동 교체 중단. 이 경우 별도 백업과 마이그레이션 작업 필요.
- 새 이미지의 DB·텔레메트리와 대시보드 조회를 확인한 후 크롤러 이미지 태그만 교체한다. 실행 중인 상시 작업과 과거 수집 작업을 재시작한다. 진행 중인 예약 작업은 끝까지 처리하고 다음 실행부터 새 이미지를 사용한다. 중지된 작업을 활성화하거나 PostgreSQL·다른 서비스를 재배포하지 않는다.
- 기동 확인 또는 교체 후 검사에 실패하면 이전 이미지로 복귀를 시도한다. SSM 시간 초과·연결 장애 시에는 원격 상태가 확정되지 않으므로 재실행 전에 서버의 `bash control.sh status`와 SSM 기록을 확인한다. 정상 배포 직후 직전 이미지로 되돌릴 때는 EC2의 `/opt/jay-collector/deploy/ec2`에서 `python3 update.py --rollback`을 사용한다. 이미지 복귀는 DB와 이미 수집된 원문을 되돌리지 않는다.
