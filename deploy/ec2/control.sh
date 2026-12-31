#!/usr/bin/env bash
# Installation never starts a unit. Activation is explicit, one service at a time.
set -euo pipefail
cd -P "$(dirname "$0")"
if [[ $EUID != 0 || $PWD != /opt/jay-collector/deploy/ec2 ]] ||
   ! grep -Fxq 'Amazon EC2' /sys/class/dmi/id/sys_vendor; then
  echo 'Run as root in the dedicated EC2 installation.' >&2
  exit 1
fi

scheduled=(news dart-daily macro)
workers=(history dart-live monitor publisher)
units=/etc/systemd/system
usage() {
  echo "Usage: control.sh preflight | install | status | start <service> | stop <service>|all" >&2
  echo "Services: ${scheduled[*]} ${workers[*]}" >&2
  exit 2
}
activation_unit() {
  case "$1" in
    news|dart-daily|macro) echo "jay-$1.timer" ;;
    history|dart-live|monitor|publisher) echo "jay-job@$1.service" ;;
    *) usage ;;
  esac
}
check_job() {
  activation_unit "$1" >/dev/null
  [[ -s private/verified && -x /usr/bin/docker ]] && cmp -s ../../REVISION private/verified || {
    echo 'Verified restore and Docker are required.' >&2; exit 1;
  }
  case "$1" in
    dart-live|dart-daily)
      [[ -s private/dart.key ]] && grep -q '[^[:space:]]' private/dart.key || {
        echo 'Missing DART key.' >&2; exit 1;
      }
      [[ $(stat -c '%a' private) == 700 && $(stat -c '%a' private/dart.key) == 444 &&
         ! -L private/dart.key ]] || {
        echo 'Use private/ mode 0700 and file-mounted DART secret mode 0444.' >&2; exit 1;
      } ;;
    publisher)
      [[ -s private/kafka.env ]] && grep -Eq "^KAFKA_BOOTSTRAP_SERVERS=[[:space:]]*['\"]?[^[:space:]#'\"]" private/kafka.env || {
        echo 'Missing KAFKA_BOOTSTRAP_SERVERS in private/kafka.env.' >&2; exit 1;
      } ;;
  esac
}
install_unit() {
  local target="$units/${2:-$1}"
  if [[ -e "$target" || -L "$target" ]]; then
    cmp "$1" "$target" || { echo "Refusing to overwrite $target" >&2; exit 1; }
  else
    install -D -m 0644 "$1" "$target"
  fi
}
stop_job() {
  local unit rc=0
  unit=$(activation_unit "$1") || return 2
  systemctl stop "$unit" || rc=1
  systemctl disable "$unit" || rc=1
  if [[ $unit == *.timer ]]; then systemctl stop "jay-job@$1.service" || rc=1; fi
  return "$rc"
}

case "${1:-}" in
  preflight|install|status) [[ $# == 1 ]] || usage ;;
  start|stop|_check) [[ $# == 2 ]] || usage ;;
  *) usage ;;
esac
# Serialize operators, leaving the systemd preflight free to run during start.
case "$1" in
  preflight)
    [[ -x /usr/bin/docker && ! -e .env && ! -e compose.override.yaml &&
       ! -e compose.override.yml && -z ${COMPOSE_FILE:-} && -z ${DOCKER_HOST:-} &&
       -z ${JAY_WORKER_IMAGE:-} &&
       -z ${COMPOSE_PROFILES:-} && ${COMPOSE_PROJECT_NAME:-jay-collector} == jay-collector ]] || {
      echo 'Use standard Docker Engine with no local Compose overrides.' >&2; exit 1;
    }
    systemctl is-active --quiet docker.service
    [[ $(docker context inspect --format '{{.Endpoints.docker.Host}}') == unix:///var/run/docker.sock ]] || {
      echo 'Use the local rootful Docker socket.' >&2; exit 1;
    }
    docker compose version
    docker compose up --help | grep -F -- '--wait-timeout' >/dev/null
    python3 -c 'import sys; sys.exit(sys.version_info < (3, 9))'
    for tool in openssl sha256sum flock cmp diff; do command -v "$tool" >/dev/null; done
    root=$(docker info --format '{{.DockerRootDir}}')
    df -h . "$root"
    systemd-analyze calendar '*-*-* 01:10:00 Asia/Seoul'
    echo 'Verify both paths are on the intended persistent disks. Check TCP 8765 is free.'
    exit 0 ;;
  _check) check_job "$2"; exit 0 ;;
  status)
    systemctl list-timers --all --no-pager jay-news.timer jay-dart-daily.timer jay-macro.timer
    systemctl list-units --all --no-pager 'jay-job@*.service'
    docker ps -a --filter label=com.docker.compose.project=jay-collector --format '{{.Names}}  {{.Status}}'
    if [[ -s private/verified ]]; then
      docker image inspect jay-collector-worker:local --format 'Worker {{.Id}}'
      docker compose exec -T db psql -X -q -v ON_ERROR_STOP=1 -U jay_crawler -d stock <health.sql
    fi
    exit 0 ;;
esac
exec 9>/run/lock/jay-collector-control.lock
flock -w 60 9
case "$1" in
  install)
    install_unit jay-job@.service
    for job in "${scheduled[@]}"; do install_unit "jay-$job.timer"; done
    for job in "${workers[@]}"; do
      install_unit jay-restart.conf "jay-job@$job.service.d/restart.conf"
    done
    install_unit jay-monitor.conf jay-job@monitor.service.d/ports.conf
    systemctl daemon-reload ;;
  start)
    check_job "$2"
    unit=$(activation_unit "$2")
    if systemctl is-active --quiet "$unit"; then
      echo "$unit already active."
      exit 0
    fi
    systemctl enable --now "$unit"
    if [[ $2 == news ]]; then systemctl start jay-job@news.service; fi ;;
  stop)
    if [[ $2 == all ]]; then
      rc=0
      for job in "${scheduled[@]}" "${workers[@]}"; do stop_job "$job" || rc=1; done
      exit "$rc"
    else
      stop_job "$2"
    fi ;;
esac
