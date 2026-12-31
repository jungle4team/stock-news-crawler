#!/usr/bin/env bash
# Run only after stopping all writers AND their launchers. Never starts/stops a collector.
set -euo pipefail
umask 077
data=$(cd "${1:?source data directory}" && pwd -P)
out=${2:?new absolute directory for the final backup}
[[ "$out" == /* && ! -e "$out" && "$out" != "$data"/* ]] || exit 2
cd -P "$(dirname "$0")"
export PGOPTIONS='-c default_transaction_read_only=on'
if [[ -n ${JAY_SOURCE_CONTAINER:-} ]]; then
  pg() { docker exec -i -e "PGOPTIONS=$PGOPTIONS" -e PGUSER=postgres -e PGDATABASE=stock "$JAY_SOURCE_CONTAINER" "$@"; }
else
  export PGDATABASE=${PGDATABASE:-stock}
  pg() { "$@"; }
  if [[ $(uname) == Darwin ]]; then
    loaded=$(launchctl list)
    if grep -Eq 'kr\.jay\.stock-news\.' <<<"$loaded"; then
      echo 'Local collector schedule still loaded. Stop it before final export.' >&2
      exit 1
    fi
    unset loaded
  fi
fi
query() {
  pg psql -X -w -qAt -v ON_ERROR_STOP=1 "$@"
}
check_idle() {
  local active
  active=$(query -c "SELECT count(*) FROM pg_stat_activity
     WHERE datname=current_database() AND pid<>pg_backend_pid() AND backend_type='client backend'")
  [[ "$active" == 0 ]] || { echo 'Close all other connections to the source DB first.' >&2; exit 1; }
}
check_idle
schemas=(-n news -n disclosure -n macro)
has_pipeline=$(query -c "SELECT to_regnamespace('pipeline') IS NOT NULL")
if [[ "$has_pipeline" == t ]]; then schemas+=(-n pipeline); fi
mkdir -m 700 "$out"
query <verify.sql >"$out/expected.tsv"
query <manifest.sql >"$out/dart.tsv"
python3 archive.py verify "$data" "$out/dart.tsv"
pg pg_dump -w -Fc --no-owner --no-privileges "${schemas[@]}" >"$out/stock.dump"
python3 archive.py pack "$data" "$out/dart.tar"
query <verify.sql | diff -u "$out/expected.tsv" -
query <manifest.sql | cmp "$out/dart.tsv" -
check_idle
cd "$out"
if command -v sha256sum >/dev/null; then
  sha256sum stock.dump expected.tsv dart.tsv dart.tar >checksums
else
  shasum -a 256 stock.dump expected.tsv dart.tsv dart.tar >checksums
fi
echo 'Backup ready. Keep the source stopped for cutover. This directory contains private data.'
