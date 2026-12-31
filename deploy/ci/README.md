# 크롤러 전용 GitHub Actions

적용 범위는 `jungle4team/stock-news-crawler` 한 곳이다. 백엔드·AI·인프라 저장소의 변경은 이 워크플로를 실행하지 않는다. 사용자 DB와 크롤링 대상은 CI에서 사용하지 않는다.

```text
PR 열기·수정 ─┐
              ├─ Crawler CI → 격리 테스트 → 복원 리허설 → 성공 또는 실패 표시
main 반영 ────┘                                  └─ main만 코드 압축본 보관
                                                           ↓
                           Crawler CD 수동 실행 → 최신 main과 압축본 확인
                                              ├─ 기본값 → 검증 종료
                                              └─ 배포 선택 + 운영 환경 허용
                                                  → OIDC → S3 → SSM → EC2
```

## 수정할 때마다 일어나는 일

1. [Crawler CI](../../.github/workflows/crawler-ci.yml)가 main 대상 PR을 열거나 갱신할 때 실행된다. `test.sh`는 Docker 내부에서 PostgreSQL 17을 따로 띄워 뉴스·공시·거시지표·Outbox와 복구 테스트를 실행한다. 수집기 테스트 실행 중 외부 네트워크를 끈다. 브라우저가 필요한 테스트는 기본 경로에서 제외한다. `requirements-s3.txt`가 병합되면 S3 모의 테스트도 켠다.
2. 테스트를 통과하면 합성 데이터로 구버전 DB와 ZIP을 복원한다. 새로 적재한 뉴스·공시의 중복 처리, 계측, 미발행 Outbox와 호출량 재복원을 확인한다. 실데이터·키를 보관하지 않는다.
3. `main`에 반영된 커밋은 CI를 다시 거친다. 성공한 리허설에서 사용한 `release.tar.gz`와 `release.sha256`만 `crawler-커밋SHA-시도번호`라는 이름으로 14일간 보관한다. 이 시점까지 AWS 접속은 없다. 산출물이 만료되면 해당 main의 CI 전체를 다시 실행한다.
4. [Crawler CD](../../.github/workflows/crawler-cd.yml)는 [수동 실행](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#workflow_dispatch) 전용이다. 기본 브랜치에 병합한 뒤 Actions → Crawler CD → Run workflow에서 `main`을 선택한다. 기본값은 **검증만**이다. 최신 main의 성공한 push CI와 패키지 내부 커밋·체크섬을 확인한다. 이전 버전·실패한 실행·타 저장소·PR 산출물은 거부한다.
5. 배포 체크박스를 선택하고 아래 운영 조건이 갖춰져야 AWS 작업이 실행된다. 승인을 기다리는 사이 main이 바뀌면 중단한다. 같은 저장소에서 두 배포가 동시에 실행되지 않는다.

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

**첫 배포는 [EC2 이전 안내](../ec2/README.md)에 따라 진행한다.** 코드 전송에는 CI 산출물을 쓴다. 서버 준비, Mac 수집 중지, 최종 백업·DB 복원, ZIP 무결성 확인과 수집기별 가동 승인은 한 번만 수행한다. CD가 이 절차를 대신 실행하지 않는다. `update.py`가 포함된 릴리스로 설치하고 `private/verified` 복원 확인과 서버 단독 수집을 검증한 뒤 CD를 활성화한다.

운영 전 GitHub와 AWS에 구성할 항목은 다음과 같다. 이 브랜치로는 계정이나 리소스가 생성되지 않는다.

- GitHub의 [배포 환경](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments) `crawler-production`에서 배포 브랜치를 `main`으로 제한한다. 팀 플랜이 지원하면 승인자를 지정한다. main 보호와 워크플로 변경 리뷰를 적용한다.
- [GitHub OIDC 연동](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)으로 배포 역할을 발급한다. 신뢰 조건에서 audience는 `sts.amazonaws.com`, subject는 해당 저장소의 `crawler-production` 환경으로 한정한다. 기본 형식 예시는 `repo:jungle4team/stock-news-crawler:environment:crawler-production`이다. 실제 조직의 subject 형식을 먼저 확인한다. 장기 AWS 키와 DB·공시 인증키를 Actions에 등록하지 않는다.
- 배포 전용 비공개 S3 버킷에 암호화와 보존 기간을 설정한다. 코드 경로는 `stock-news-crawler/<revision>/<sha256>.tar.gz`다. 공시 ZIP 저장 위치와 독립적이다. GitHub 역할에 해당 경로의 `s3:PutObject`, 전용 문서와 지정한 EC2 한 대에 대한 `ssm:SendCommand`, 결과 확인용 `ssm:GetCommandInvocation`만 부여한다. 별도 KMS 키를 쓰면 해당 키에 필요한 권한도 검토한다.
- 대상 EC2는 AWS CLI, Systems Manager 관리 연결과 [ENV_VAR 입력을 지원하는 SSM Agent](https://docs.aws.amazon.com/systems-manager/latest/userguide/documents-schemas-features.html)가 필요하다. 인스턴스 역할에 해당 경로의 `s3:GetObject`를 부여한다. [전용 명령 문서](JayCrawlerUpdate.yaml)를 같은 리전에 `JayCrawlerUpdate`라는 이름으로 등록한다. 명령은 버킷·커밋·해시만 입력받는다. Actions에서 SSH 키나 임의 서버 명령을 보내지 않는다.

| crawler-production 환경 변수 | 값 |
| --- | --- |
| `AWS_REGION` | 대상 리전 |
| `CRAWLER_ROLE_ARN` | OIDC로 맡을 배포 역할 ARN |
| `CRAWLER_BUCKET` | 점이 없는 배포용 S3 버킷 이름 |
| `CRAWLER_INSTANCE_ID` | 준비된 수집 서버 한 대의 인스턴스 ID |
| `CRAWLER_CD_ENABLED` | 준비 전에는 비워 두고 활성화 시에만 `true` |

## 변경과 복구 범위

`send.sh`가 승인한 압축본을 전송하고 SSM의 실제 성공 응답까지 기다린다. `update.py`는 서버에서 해시와 SQL·호스트 설정 호환성을 다시 확인한다. 소스는 동일하지만 서버에서 이미지를 다시 빌드하므로 플랫폼과 설치 시점에 따라 의존성 버전이 달라질 수 있다.

- 검증 실패 시 기존 이미지 유지. SQL이나 Compose·systemd·이전 스크립트가 달라지면 자동 교체 중단. 이 경우 별도 백업과 마이그레이션 작업 필요.
- 새 이미지의 DB·텔레메트리와 대시보드 조회를 확인한 후 크롤러 이미지 태그만 교체한다. 실행 중인 상시 작업과 과거 수집 작업을 재시작한다. 진행 중인 예약 작업은 끝까지 처리하고 다음 실행부터 새 이미지를 사용한다. 중지된 작업을 활성화하거나 PostgreSQL·다른 서비스를 재배포하지 않는다.
- 기동 확인 또는 교체 후 검사에 실패하면 이전 이미지로 복귀를 시도한다. SSM 시간 초과·연결 장애 시에는 원격 상태가 확정되지 않으므로 재실행 전에 서버의 `bash control.sh status`와 SSM 기록을 확인한다. 정상 배포 직후 직전 이미지로 되돌릴 때는 EC2의 `/opt/jay-collector/deploy/ec2`에서 `python3 update.py --rollback`을 사용한다. 이미지 복귀는 DB와 이미 수집된 원문을 되돌리지 않는다.
