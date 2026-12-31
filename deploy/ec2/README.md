# JAY 크롤러 1차 배포

전용 Ubuntu EC2 한 대에 PostgreSQL 17, 뉴스와 공시 수집기, 거시지표 증분 수집기, 대시보드를 올린다. 새 기사와 검증된 공시 원문은 DB에 버전과 Outbox를 함께 기록한다. 거시지표는 별도 테이블에 적재한다. **복원과 서비스 설치만으로는 수집·발행·예약이 시작되지 않는다.**

## 1. AWS 없이 로컬에서 검증

저장소 루트에서 실행한다. Python 3.9 이상, Bash, Git main 이력에 있는 `3e29ea3`, OpenSSL, Docker Engine과 Compose 플러그인이 필요하다. 처음에는 공개 이미지와 Python 패키지를 내려받는다. 리허설의 DB와 작업 컨테이너는 외부 수집망에 연결하지 않는다.

```bash
git rev-parse HEAD
bundle="$(mktemp -d)/bundle"
bash deploy/ec2/rehearse.sh "$bundle"
python3 deploy/ec2/release.py "$bundle" "$(git rev-parse HEAD)"
```

- `rehearse.sh`는 임시 PG17에 구버전 스키마와 합성 데이터만 넣는다. 백업 손상 거부, 복원 전후 대조, 중복 설치·무단 실행 차단, 뉴스·공시 재저장과 롤백, 대시보드 API, 기존 Outbox·공시 한도 재복원을 검증한다. 종료 시 이 테스트가 만든 임시 자원만 정리한다.
- `package.sh`는 **현재 HEAD의 애플리케이션 코드**와 현재 작업 트리의 지정된 배포 파일을 묶는다. `REVISION`은 앱 커밋이다. 같은 앱 커밋에서 배포 파일이 바뀌면 아카이브 체크섬도 달라질 수 있다. 초기 설치에는 `release.tar.gz`와 `release.sha256`을 사용한다. 검증된 이미지 `worker.tar.gz`와 `worker.sha256`은 GitHub Actions가 ECR 등록에 사용한다. DB, 실제 ZIP, 로그, 설정 키, Git 이력은 포함하지 않는다.
- 배포 기본값은 브라우저 복구 비활성, ZIP은 서버 디스크 보관이다. Kafka 브로커·AI 워커·공시 ZIP의 S3 전환은 별도 작업이다. 워커 이미지는 비공개 ECR에 보관한다.

## 2. 이관 전 서버 준비

서울 리전의 대상 계정·비용·보존 정책과 관리 접속 방법을 확정한다. 이 절차는 Ubuntu 24.04, GitHub CI 이미지와 아키텍처가 같은 x86_64 Nitro 호스트(DMI `Amazon EC2`), AWS CLI v2, 표준 rootful Docker Engine과 Compose 플러그인, systemd를 전제로 한다. 서버 명령은 root 셸에서 실행한다.

- 관리 접속과 파일 전송은 팀에서 승인한 비공개 경로를 사용한다. DB 포트는 호스트에 게시하지 않는다. 대시보드는 EC2의 `127.0.0.1:8765`에 한정한다. 보안 그룹에 5432·8765 인바운드를 추가하지 않는다. 외부 수집 대상과 패키지 저장소로의 연결은 필요하다.
- 암호화된 영구 디스크와 별도 백업 경로를 준비한다. `/opt/jay-collector/deploy/ec2/private/data`는 ZIP, Docker 데이터 루트의 `jay-collector_pgdata`는 DB다. 두 경로가 모두 영속화되는지, 재부팅 시 디스크가 Docker보다 먼저 마운트되는지 확인한다. 압축본·복원본·DB 인덱스·WAL·증가분을 감안한다. DART 실행에는 데이터 경로와 컨테이너 루트 모두 10 GiB 이상의 여유를 둔다.
- [GitHub 환경과 ECR 권한](../ci/README.md#운영-환경-준비)을 설정하고 Crawler CD의 `publish`를 실행한다. 결과에 표시된 `저장소URI@sha256:…` 전체를 서버 셸의 `ECR_IMAGE` 변수에 설정한다. 같은 main CI 산출물의 `release.tar.gz`와 `release.sha256`만 0700 디렉터리 `/root/jay-import`에 전송한다. `worker.tar.gz`는 직접 복사할 필요가 없다.
- 아래 명령으로 초기 설치 패키지와 ECR 접근을 확인하고 원본 중단 시간을 잡는다. 이때는 수집을 시작하지 않는다.

```bash
set -euo pipefail
umask 077
cd /root/jay-import
sha256sum -c release.sha256
mkdir -m 700 /opt/jay-collector
tar -xzf release.tar.gz --no-same-owner -C /opt/jay-collector
cd /opt/jay-collector
cat REVISION
bash deploy/ec2/control.sh preflight
docker pull postgres:17
cd deploy/ec2
: "${ECR_IMAGE:?set the exact image URI from the publish summary}"
read -r bootstrap _ </root/jay-import/release.sha256
python3 -B update.py --bootstrap "$ECR_IMAGE" "$bootstrap"
```

## 3. 이관 시점에만 원본 백업

Mac의 수집 예약과 실행 중 프로세스를 모두 멈추고 재시작되지 않는지 확인한다. 뉴스·과거 수집·공시·거시지표·발행기와 대시보드, DB 도구도 닫는다. 두 서버의 DB 잠금과 API 사용량은 공유되지 않는다. **AWS와 Mac에서 동시에 수집하지 않는다.** 원본을 다시 가동했다면 예전 덤프를 폐기 대상으로 표시하고 새 백업을 만든다.

원본 Mac에서 `SOURCE_DATA`는 **기존 수집기가 쓰던 data 디렉터리**로 지정한다. `pg_dump`와 `psql`은 PostgreSQL 17 클라이언트를 사용한다. 접속은 로컬 PostgreSQL 설정이나 환경변수를 이용하고 명령행에 암호를 넣지 않는다.

```bash
umask 077
: "${SOURCE_DATA:?set the original data directory}"
backup="$(mktemp -d)/stock-backup"
PGHOST=localhost PGDATABASE=stock bash deploy/ec2/export.sh "$SOURCE_DATA" "$backup"
```

`export.sh`는 다른 DB 연결, 백업 전후 집계·진행 상태·원문 목록 차이를 검사한다. 이 검사는 수집기 중지를 대체할 수 없다. `news`, `disclosure`, `macro`, 존재 시 `pipeline`만 포함한다. 공시 원본 ZIP, 이전 버전, 일일 완료 표시를 보존한다. 로그와 SQLite 계측 이력은 새로 시작한다.

`stock.dump`, `expected.tsv`, `dart.tsv`, `dart.tar`, `checksums`를 한 세트로 암호화된 연결을 통해 `/root/jay-import`로 복사한다. 백업에는 비공개 데이터가 있으므로 Git이나 이미지에 넣지 않는다. 체크섬은 전송 오류 검사용이다. 출처를 신뢰할 수 있는 백업만 복원한다.

## 4. 비어 있는 대상에 복원

```bash
cd /opt/jay-collector/deploy/ec2
bash prepare.sh /root/jay-import "${ECR_IMAGE:?set the same published image URI}"
bash control.sh install
bash control.sh status
```

1. 백업과 초기 설치 파일의 체크섬 확인 → ECR 이미지의 커밋·설치 파일·호스트 설정 대조 → `private/ecr-repository`에 저장소 고정 → ZIP 경로·길이·SHA-256·CRC·주 XML 검사 → PostgreSQL 초기화와 비관리자 역할 분리 → 단일 트랜잭션 복원.
2. 원본 대조 → `schema.sql` → `history.sql` → `disclosure/schema.sql` → `disclosure/documents.sql` → `macro/schema.sql` 순으로 한 트랜잭션 적용 → 동일 기준 재대조. 기존 뉴스와 공시를 자동으로 소급 발행하지 않는다.
3. 기사·대기열·체크포인트·시퀀스·공시·지표·기존 Outbox 집계와 ZIP 목록 비교, 쓰기 경로와 읽기 전용 대시보드 조회 점검. 모든 행의 내용 전체를 대조하는 검사는 아니다. 등록되지 않은 정상 ZIP은 `extra`로 표시한다. 값이 있으면 원인을 확인한 뒤 가동한다.
4. 성공한 경우에만 `private/verified`를 생성한다. `install`은 systemd 유닛 파일을 설치한다. 기존 설치·볼륨 또는 다른 내용의 유닛을 자동 덮어쓰지 않는다. 실패하면 로그와 부분 복원 상태부터 보존하고 새 대상에서 다시 검증한다.

## 5. 승인 후 단계별 가동

`bash control.sh start 작업명`은 해당 서비스 또는 타이머를 활성화하고 재부팅 후에도 유지한다. 한 단계씩 실행해 DB 변화를 확인한다. `stop 작업명`은 해당 예약과 실행을 중지한다. `stop all`은 DB와 데이터를 남긴다.

| 권장 순서 | 작업명 | 동작과 확인 사항 |
| --- | --- | --- |
| 1 | `monitor` | 읽기 전용 DB 계정. 승인된 터널로 로컬 8765를 호스트 8765에 연결하고 `http://127.0.0.1:8765/api/status` 확인 |
| 2 | `news` | 즉시 한 번, 이후 매시 02·07·…·57분 KST. 신규 저장·403·429·503·Outbox 확인 |
| 3 | `dart-live` | 당일 목록과 공시 ZIP. 한 회차 종료 후 기본 300초 대기 |
| 4 | `dart-daily` | 매일 01시 10분 KST 전일 누락 대조와 과거 공시 보충 |
| 5 | `macro` | 09시와 13시 KST 증분 수집. 지표별 초기 기준일이 모두 있어야 함 |
| 6 | `history` | 뉴스 1번 작업을 이어서 처리하고 대상 매체의 2025년 1월부터 앞 구간까지 확장. 초기 Outbox 소급 등록과 별개 |
| 보류 | `publisher` | Kafka 브로커·토픽·소비자·통신 방식 확인 후 별도 승인 시 가동 |

공시용 키는 서버에서만 주입한다. 예를 들어 승인된 비밀 저장소에서 원문 한 줄만 담은 임시 파일을 준비한 뒤 아래처럼 설치한다. `private/`는 root만 통과 가능하게 0700을 유지한다. 내부의 파일 기반 시크릿은 컨테이너 UID 17001이 읽을 수 있도록 0444를 사용한다. 명령행·이미지·공유 로그에 키를 남기지 않는다.

```bash
install -m 0444 /root/jay-secrets/dart.key private/dart.key
```

`private/dart.env`의 기본값은 일 18,000회, 실시간 예약분 10,000회다. 실제 발급 계정의 남은 한도에 맞춘다. 구버전 DB에 당일 호출 이력이 없다면 기존 사용분을 빼거나 다음 한국 날짜까지 공시 가동을 보류한다. 새벽 공시와 거시지표 타이머는 놓친 실행을 재개할 수 있다.

```bash
bash control.sh start monitor
bash control.sh status
journalctl -u jay-job@monitor.service --no-pager -n 40
```

시작 명령의 성공만으로 수집 성공을 판정하지 않는다. 작업별 로그와 `status`에서 최근 저장 시각, 대기 건수, 공시 한도, 미발행 이벤트 수를 확인한다. 미발행 증가는 발행기를 끈 동안 예상되는 동작이다. 이미지에 포함된 발행기는 `private/kafka.env`의 `KAFKA_BOOTSTRAP_SERVERS`와 두 토픽 `documents.collected.realtime`, `documents.collected.backfill`이 필요하다. 현재 발행기에는 별도 TLS·SASL 설정이 없다. 전송 보안 요구와 맞지 않으면 비활성 상태를 유지한다. 과거 원문 등록은 AI 워커의 전체 완료 키를 받은 후 저장소 `docs/initial-backfill.md` 절차를 별도로 검토한다.

## 6. 운영 백업과 복구

다음 명령은 실제 운영 작업을 중지한다. 점검 시간에만 실행한다.

```bash
cd /opt/jay-collector/deploy/ec2
bash control.sh stop all
bash control.sh status
db_id=$(docker compose ps -q db)
test -n "$db_id" && JAY_SOURCE_CONTAINER="$db_id" bash export.sh private/data "/root/stock-$(date +%Y%m%d-%H%M%S)"
```

초기 설치 패키지와 체크섬, 해당 ECR 다이제스트, 운영 중인 다이제스트, 백업 세트를 별도의 암호화된 저장소에 보관한다. 복구에 필요한 이미지가 ECR 만료 정책으로 지워지지 않게 관리한다. 가동 목록과 비밀값 관리 경로도 따로 관리한다. 복구는 빈 서버에서 2~5단계를 반복한다. 정기 백업과 디스크·적체 경보의 주기와 담당자는 가동 전에 정한다.

- AWS에서 새 데이터가 생기기 전에는 AWS 작업을 전부 중지한 후 원본을 재개할 수 있다.
- 쓰기 시작 후에는 마지막 AWS 백업과 ZIP·시퀀스·Outbox 발행 여부·당일 공시 한도를 먼저 확인한다. 구버전 DB를 바로 켜면 새 데이터가 유실되거나 발행이 중복될 수 있다.
- 앱 변경은 [Crawler CD의 `deploy`와 복구 절차](../ci/README.md#변경과-복구-범위)를 따른다. SQL·호스트 파일 변경은 별도 대상에서 백업 복원부터 검증한다. 기존 `private/`를 덮어쓰거나 운영 호스트에서 볼륨 삭제 옵션을 사용하지 않는다.
