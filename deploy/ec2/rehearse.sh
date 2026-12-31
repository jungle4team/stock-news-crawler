#!/usr/bin/env bash
# Synthetic integration rehearsal. No host DB credentials or real collector input.
set -euo pipefail
umask 077
unset CDPATH
release_dir=${1-}
if [[ $# -gt 1 || ( $# -eq 1 && ( $release_dir != /* || -e $release_dir || -L $release_dir ) ) ]]; then
  echo "Usage: bash rehearse.sh [absolute-new-release-dir]" >&2
  exit 2
fi
cd -P "$(dirname "$0")"
here=$PWD
# Last first-parent main revision before #18 added the news Outbox (merge of #12).
legacy=3e29ea3b97e958791f72fdebfb995a6badf50af4
git merge-base --is-ancestor "$legacy" HEAD || {
  echo "Missing pre-Outbox main history. Check out the full history (fetch-depth: 0)." >&2
  exit 1
}
unset COMPOSE_PROFILES COMPOSE_FILE JAY_SOURCE_CONTAINER JAY_WORKER_IMAGE
COMPOSE_PROJECT_NAME="jaycheck$(openssl rand -hex 8)"
export COMPOSE_PROJECT_NAME
tmp=$(mktemp -d "${TMPDIR:-/tmp}/jaycheck.XXXXXXXX")
tmp=$(cd "$tmp" && pwd -P)
source_db=
monitor_id=
stack=
verify_release() (
  cd "$1"
  if command -v sha256sum >/dev/null; then sha256sum -c release.sha256; else shasum -a 256 -c release.sha256; fi
)
restore_host_owner() {
  # A non-root Linux runner cannot traverse the worker's 0700 bind mount after restore.
  docker compose run --rm -T --no-deps --user 0 --cap-add CHOWN --cap-add DAC_OVERRIDE \
    --entrypoint chown check -R "$(id -u):$(id -g)" /srv/jay/data
}
cleanup() {
  set +e
  if [[ -n $monitor_id ]]; then docker stop --time 5 "$monitor_id" >/dev/null; fi
  if [[ -n $source_db ]]; then docker stop --time 10 "$source_db" >/dev/null; fi
  if [[ $stack == "$tmp/target/deploy/ec2" && $COMPOSE_PROJECT_NAME =~ ^jaycheck[0-9a-f]{16}$ ]]; then
    if [[ -d "$stack/private/data" && ! -w "$stack/private/data" ]]; then
      (cd "$stack" && restore_host_owner)
    fi
    # No Compose resources exist until the private environment files are ready.
    if [[ -f "$stack/private/kafka.env" ]]; then
      (cd "$stack" && docker compose --profile manual down --volumes --remove-orphans)
    fi
  fi
  docker image rm "$COMPOSE_PROJECT_NAME-worker:local" >/dev/null 2>&1 || true
  cd "$here" || return 1
  python3 -c 'import shutil,sys; shutil.rmtree(sys.argv[1])' "$tmp"
}
trap cleanup EXIT
trap 'exit 1' INT TERM
python3 -B -m unittest discover -s tests -p 'test_*.py'
bash package.sh "$tmp/bundle"
cd "$tmp/bundle"
cat release.sha256
verify_release "$tmp/bundle"
# Verify the bootstrap archive and compute its host compatibility label before adding test files.
mkdir "$tmp/candidate"
cp release.tar.gz release.sha256 "$tmp/candidate/"
python3 -B - "$here" "$tmp" <<'PYTHON'
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import update
tmp = Path(sys.argv[2])
base = tmp / "bundle/release"
digest = (tmp / "candidate/release.sha256").read_text().split()[0]
revision = (base / "REVISION").read_text().strip()
update.unpack(tmp / "candidate", revision, digest, base).rename(tmp / "target")
PYTHON
python3 "$here/tests/fixture.py" "$tmp/legacy"
source_db=$(docker run -d --rm --network none -e POSTGRES_HOST_AUTH_METHOD=trust \
  postgres:17 -c listen_addresses='')
for _ in {1..60}; do
  if docker exec "$source_db" grep -q postgres /proc/1/comm &&
     docker exec "$source_db" pg_isready -q -U postgres; then break; fi
  sleep 1
done
docker exec "$source_db" createdb -U postgres stock
{
  for f in schema.sql history.sql disclosure/schema.sql disclosure/documents.sql macro/schema.sql; do
    git -C "$here/../.." show "$legacy:$f"
    printf '\n'
  done
  cat "$tmp/legacy/fixture.sql"
} | docker exec -i "$source_db" psql -qX -U postgres -d stock -v ON_ERROR_STOP=1
cd "$tmp/target/deploy/ec2"
export COMPOSE_FILE=compose.yaml:isolated.yaml
worker="$COMPOSE_PROJECT_NAME-worker:local"
revision=$(cat ../../REVISION)
read -r bootstrap _ <"$tmp/bundle/release.sha256"
host=$(python3 -B -c 'from pathlib import Path; import update; print(update.host_digest(Path.cwd().parents[1]))')
docker build --provenance=false -t "$worker" -f Dockerfile \
  --label "org.opencontainers.image.revision=$revision" \
  --label "io.jay.host-sha256=$host" --label "io.jay.bootstrap-sha256=$bootstrap" ../..
python3 -B - "$worker" "$revision" "$bootstrap" <<'PYTHON'
from pathlib import Path
import sys, update
update.validate_image(sys.argv[1], sys.argv[2], Path.cwd().parents[1], sys.argv[3])
PYTHON
printf 'networks:\n  egress: {internal: true}\n  dashboard: {internal: true}\n' >isolated.yaml
JAY_SOURCE_CONTAINER="$source_db" bash export.sh "$tmp/legacy/data" "$tmp/backup"
cp "$tmp/backup/checksums" "$tmp/good"
echo invalid >>"$tmp/backup/checksums"
if bash prepare.sh "$tmp/backup" || [[ -e private ]]; then echo "Bad checksum accepted" >&2; exit 1; fi
cp "$tmp/good" "$tmp/backup/checksums"
stack=$PWD
bash prepare.sh "$tmp/backup"
cmp private/verified ../../REVISION
python3 -B - "$COMPOSE_PROJECT_NAME-worker:local" <<'PYTHON'
import sys, update
update.check_image(sys.argv[1])
PYTHON
if bash prepare.sh "$tmp/backup"; then echo "Reused private data" >&2; exit 1; fi
if docker compose run --rm -T --no-deps news >"$tmp/blocked" 2>&1; then exit 1; fi
grep -Fq 'explicit per-job activation required' "$tmp/blocked"
docker compose run --rm -T --no-deps check smoke
docker compose exec -T db psql -qXAt -U jay_crawler -d stock -v ON_ERROR_STOP=1 <verify.sql | cmp "$tmp/backup/expected.tsv" -
monitor_id=$(docker compose run --rm -T -d --no-deps -e JAY_ACTIVATE=monitor monitor)
docker exec -i "$monitor_id" python - <<'PY'
import json, time, urllib.request
for attempt in range(30):
    try:
        with urllib.request.urlopen("http://127.0.0.1:8765/api/status", timeout=10) as res:
            status = json.load(res)
        assert status["metrics"]["available"], "SQLite WAL not readable by monitor"
        assert isinstance(status["queues"], list)
        assert status["run"]["id"] == 1
        assert status["macro"]["series"] and "error" not in status["dart"]
        break
    except OSError:
        if attempt == 29:
            raise
        time.sleep(0.5)
print("Monitor API and checkpoint passed.")
PY
echo 'Synthetic migration, activation guard, Outbox and monitor rehearsal passed.'
docker stop --time 5 "$monitor_id" >/dev/null
monitor_id=
# Confirm the migration can be backed up again without losing the shared quota
# or replaying an existing pending event. This data is confined to the fixture.
docker compose exec -T db psql -X -q -U jay_crawler -d stock -v ON_ERROR_STOP=1 <<'SQL'
INSERT INTO disclosure.api_usage(day,calls,historical,blocked,last_live_retry)
VALUES ('2026-12-30',7,3,false,true);
SELECT pipeline.capture('DART',filing_id,'BACKFILL',input,'BACKFILL',NULL,NULL,NULL)
FROM disclosure.archive_candidates;
SQL
restore_host_owner
JAY_SOURCE_CONTAINER="$(docker compose ps -q db)" bash export.sh private/data "$tmp/roundtrip"
grep -Fq 'pipeline.outbox|DART|BACKFILL|1|0|' "$tmp/roundtrip/expected.tsv"
grep -Fq 'disclosure.api_usage|2026-12-30|7|3|f|true' "$tmp/roundtrip/expected.tsv"
[[ $(wc -l <"$tmp/roundtrip/dart.tsv") -eq 2 ]]
# Recreate only this unique test project's volume from its second backup.
[[ $COMPOSE_PROJECT_NAME =~ ^jaycheck[0-9a-f]{16}$ && $PWD == "$tmp/target/deploy/ec2" ]]
docker compose --profile manual down --volumes
mv private "$tmp/first-restore"
bash prepare.sh "$tmp/roundtrip"
docker compose exec -T db psql -X -q -v ON_ERROR_STOP=1 -U jay_crawler -d stock <health.sql
restore_host_owner
echo 'Roundtrip passed with pending DART Outbox, archived ZIP and daily quota intact.'
if [[ -n $release_dir ]]; then
  # Return the exact tested bytes. Do not rebuild or copy the fixture, credentials or database.
  mkdir -m 700 "$release_dir"
  cp "$tmp/bundle/release.tar.gz" "$tmp/bundle/release.sha256" "$release_dir/"
  verify_release "$release_dir"
  docker image save "$worker" | gzip -1 >"$release_dir/worker.tar.gz"
  (
    cd "$release_dir"
    if command -v sha256sum >/dev/null; then
      sha256sum worker.tar.gz >worker.sha256
    else
      shasum -a 256 worker.tar.gz >worker.sha256
    fi
  )
  python3 -B release.py "$release_dir" "$revision"
fi
