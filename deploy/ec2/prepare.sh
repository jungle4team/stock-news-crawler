#!/usr/bin/env bash
# First restore only. A failed restore must be investigated in place or retried on a fresh target.
set -euo pipefail
umask 077
input=$(cd "${1:?verified backup directory}" && pwd -P)
cd -P "$(dirname "$0")"
project=${COMPOSE_PROJECT_NAME:-jay-collector}
if [[ -e private || -L private ]]; then
  echo 'Existing installation. Refusing to overwrite private state.' >&2; exit 1
fi
if [[ $project == jay-collector ]]; then
  [[ $# == 2 ]] || { echo 'Expected backup directory and ECR repository@sha256:digest' >&2; exit 2; }
  bash control.sh preflight
elif [[ ! $project =~ ^jaycheck[0-9a-f]{16}$ ]]; then
  echo 'Unexpected Compose project.' >&2; exit 1
fi
volumes=$(docker volume ls -q)
if grep -Fxq "${project}_pgdata" <<<"$volumes"; then
  echo 'Existing PG volume. Refusing to replace or modify it.' >&2; exit 1
fi
(
  cd "$input" || exit 1
  for file in stock.dump expected.tsv dart.tsv dart.tar checksums; do
    [[ -f $file && ! -L $file ]] || exit 1
  done
  [[ -s stock.dump && -s expected.tsv && -s dart.tar ]] || exit 1
  if command -v sha256sum >/dev/null; then
    sha256sum stock.dump expected.tsv dart.tsv dart.tar | cmp checksums -
  else
    shasum -a 256 stock.dump expected.tsv dart.tsv dart.tar | cmp checksums -
  fi
) || { echo 'Backup checksum or file set mismatch.' >&2; exit 1; }
if [[ $project == jay-collector ]]; then
  # The operator has extracted the matching verified GitHub bootstrap archive.
  (cd "$input" && sha256sum -c release.sha256)
  bootstrap=$(sha256sum "$input/release.tar.gz")
  python3 -B update.py --bootstrap "$2" "${bootstrap%% *}"
fi
mkdir -m 700 private
if [[ $project == jay-collector ]]; then
  printf '%s\n' "${2%@*}" >private/ecr-repository
fi
python3 archive.py unpack "$input/dart.tar" private/data
python3 archive.py verify private/data "$input/dart.tsv"
# SQLite needs to create WAL sidecars even with mode=ro after the last writer exits.
mkdir -m 700 private/data/telemetry
ln -s telemetry/monitor.sqlite3 private/data/monitor.sqlite3
openssl rand -hex 32 >private/admin
writer=$(openssl rand -hex 32)
reader=$(openssl rand -hex 32)
printf 'postgresql://jay_crawler:%s@db:5432/stock\n' "$writer" >private/writer.dsn
printf 'postgresql://jay_monitor:%s@db:5432/stock\n' "$reader" >private/reader.dsn
printf 'DART_DAILY_CALLS=18000\nDART_LIVE_RESERVE=10000\nDART_POLL_SECONDS=300\n' >private/dart.env
touch private/dart.key private/kafka.env
# File-backed Compose secrets are bind mounts. Only root may traverse private/ on the host.
chmod 0444 private/admin private/writer.dsn private/reader.dsn private/dart.key
docker compose --profile manual config --quiet
docker compose up --wait --wait-timeout 120 -d db
docker compose exec -T db psql -X -q -U postgres -v ON_ERROR_STOP=1 <<SQL
CREATE ROLE jay_crawler LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB PASSWORD '$writer';
CREATE ROLE jay_monitor LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB PASSWORD '$reader';
ALTER ROLE jay_monitor SET default_transaction_read_only=on;
CREATE DATABASE stock OWNER jay_crawler;
REVOKE ALL ON DATABASE stock FROM PUBLIC;
GRANT CONNECT ON DATABASE stock TO jay_monitor;
SQL
unset writer reader
docker compose exec -T db pg_restore -U jay_crawler -d stock \
  --single-transaction --no-owner --no-privileges <"$input/stock.dump"
query() {
  docker compose exec -T db psql -X -qAt -U jay_crawler -d stock -v ON_ERROR_STOP=1 "$@"
}
compare() {
  query <verify.sql >private/restored.tsv
  diff -u "$input/expected.tsv" private/restored.tsv
  query <manifest.sql | cmp "$input/dart.tsv" -
}
compare
{
  for sql in schema.sql history.sql disclosure/schema.sql disclosure/documents.sql macro/schema.sql; do
    cat "../../$sql"
    printf '\n'
  done
  cat <<'SQL'
GRANT USAGE ON SCHEMA news, disclosure, macro TO jay_monitor;
GRANT SELECT ON ALL TABLES IN SCHEMA news, disclosure, macro TO jay_monitor;
SQL
} | query --single-transaction -f -
compare
docker compose run --rm -T --no-deps --user 0 --cap-add CHOWN --cap-add DAC_OVERRIDE \
  --entrypoint chown check -R 17001:17001 /srv/jay/data
docker compose run --rm -T --no-deps check
docker compose run --rm -T --no-deps monitor check-reader
cp ../../REVISION private/verified
echo "Restore verified. No collector, timer, monitor or Kafka publisher started."
