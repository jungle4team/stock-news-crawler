#!/usr/bin/env bash
# The caller has checked the protected main revision and obtained short-lived credentials.
set +x
set -euo pipefail
export LC_ALL=C AWS_PAGER='' AWS_CLI_AUTO_PROMPT=off

fail() { echo "$1" >&2; exit 1; }
[[ $# == 3 ]] || fail 'Expected an absolute release path, revision and SHA-256.'
archive=$1 revision=$2 digest=$3
bucket=${CRAWLER_BUCKET:-} instance=${CRAWLER_INSTANCE_ID:-}
[[ $archive == /* && -s $archive && -f $archive && ! -L $archive ]] || fail 'Invalid release file.'
[[ $revision =~ ^[0-9a-f]{40}$ && $digest =~ ^[0-9a-f]{64}$ ]] || fail 'Invalid release identifiers.'
[[ $revision == "${GITHUB_SHA:-$revision}" ]] || fail 'Unexpected workflow revision.'
[[ $bucket =~ ^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$ ]] || fail 'Invalid deployment bucket.'
[[ $instance =~ ^i-[0-9a-f]{17}$ ]] || fail 'Expected one EC2 instance ID.'
[[ ${AWS_REGION:-} =~ ^[a-z]{2}(-[a-z]+){1,3}-[1-9][0-9]*$ ]] || fail 'Invalid AWS region.'

# Recheck the download against the digest approved by the previous job.
[[ $archive == */release.tar.gz ]] || fail 'Expected release.tar.gz.'
verified=$(python3 "${BASH_SOURCE[0]%/*}/../ec2/release.py" "${archive%/*}" "$revision" 2>/dev/null) ||
  fail 'Release verification failed.'
[[ $verified == "$digest" ]] || fail 'Release digest changed.'

destination="s3://$bucket/stock-news-crawler/$revision/$digest.tar.gz"
aws s3 cp "$archive" "$destination" --region "$AWS_REGION" --only-show-errors \
  --checksum-algorithm SHA256 >/dev/null 2>&1 || fail 'Release upload failed.'

parameters=$(printf '{"Revision":["%s"],"Digest":["%s"],"Bucket":["%s"]}' "$revision" "$digest" "$bucket")
# A lost response must not cause an automatic second deployment.
command_id=$(AWS_MAX_ATTEMPTS=1 aws ssm send-command --region "$AWS_REGION" \
  --instance-ids "$instance" --document-name JayCrawlerUpdate --parameters "$parameters" \
  --timeout-seconds 60 --query Command.CommandId --output text 2>/dev/null) || fail 'SSM dispatch failed. Check Run Command before retrying.'
[[ $command_id =~ ^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$ ]] || fail 'Unconfirmed SSM command ID.'

# Check only the named step. Do not print the CLI response or the remote log.
deadline=$((SECONDS + 900))
for ((attempt=0; attempt<90 && SECONDS<deadline; attempt++)); do
  if result=$(aws ssm get-command-invocation --region "$AWS_REGION" --instance-id "$instance" \
      --command-id "$command_id" --plugin-name updateCrawler \
      --query '[Status,ResponseCode]' --output text 2>&1); then
    case "$result" in
      $'Success\t0') echo 'Crawler update completed.'; exit 0 ;;
      Pending$'\t'*|InProgress$'\t'*|Delayed$'\t'*) ;;
      *) fail 'Crawler update did not succeed. Check the SSM invocation.' ;;
    esac
  elif [[ $result != *InvocationDoesNotExist* ]]; then
    fail 'SSM status unavailable. Check the invocation before retrying.'
  fi
  sleep 10
done
fail 'SSM verification timed out. Check the invocation before retrying.'
