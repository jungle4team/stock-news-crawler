#!/usr/bin/env bash
# Run the same isolated collector tests on a developer machine and a Linux runner.
set -euo pipefail
cd "$(dirname "$0")/../.."

image="jay-collector-ci:test-$$-${RANDOM}-${RANDOM}"
docker build -f deploy/ci/Dockerfile.test -t "$image" .
trap 'docker image rm "$image" >/dev/null || true' EXIT

s3=0
if [[ -f requirements-s3.txt ]]; then s3=1; fi
# No host mounts or published ports. Recovery tests use the macOS path /private/tmp.
docker run --rm --init --network none --read-only --cap-drop ALL \
    --security-opt no-new-privileges --shm-size 256m \
    --tmpfs /tmp:mode=1777 --tmpfs /private/tmp:mode=1777 --tmpfs /suite/data:mode=1777 \
    -e TEST_PIPELINE=1 -e TEST_RECOVERY=1 -e TEST_S3="$s3" "$image"
