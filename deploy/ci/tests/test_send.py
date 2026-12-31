"""Run send.sh against a private PATH with no AWS executable or credentials."""
import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest


CI = Path(__file__).resolve().parents[1]
REVISION = '1f' * 20
INSTANCE = 'i-0123456789abcdef0'
BUCKET = 'jay-ci-fixture'
REGION = 'ap-northeast-2'
COMMAND = '12345678-1234-1234-1234-123456789abc'
AWS = r'''#!/bin/bash
set -eu
printf '%s\t' "$@" >>calls
printf '\n' >>calls
case "$2" in
  cp) [[ $SCENARIO != upload ]] || { echo omitted-output; exit 1; } ;;
  send-command)
    [[ $SCENARIO != dispatch ]] || { echo omitted-output >&2; exit 1; }
    [[ $SCENARIO != invalid_id ]] || { echo omitted-output; exit 0; }
    echo "$ID" ;;
  get-command-invocation)
    case "$SCENARIO" in
      success)
        if [[ ! -e first ]]; then
          : >first; echo 'InvocationDoesNotExist omitted-output' >&2; exit 1
        elif [[ ! -e second ]]; then
          : >second; printf 'InProgress\t-1\n'
        else
          printf 'Success\t0\n'
        fi ;;
      denied) echo 'AccessDenied omitted-output' >&2; exit 1 ;;
      timeout) printf 'Pending\t-1\n' ;;
      nonzero) printf 'Success\t1\n' ;;
      *) printf 'Failed\t1\nomitted-output\n' ;;
    esac ;;
  *) exit 2 ;;
esac
'''


class SendTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        (self.root / 'python3').symlink_to(sys.executable)
        for name, content in [('aws', AWS), ('sleep', '#!/bin/bash\nexit 0\n')]:
            executable = self.root / name
            executable.write_text(content)
            executable.chmod(0o700)
        self.release = self.root / 'release' / 'release.tar.gz'
        self.release.parent.mkdir()
        self.package(REVISION)

    def package(self, *revisions):
        with tarfile.open(self.release, 'w:gz') as archive:
            for name in ('deploy/ec2/Dockerfile', 'deploy/ec2/prepare.sh', 'pipeline/archive.py',
                         'crawler.py', 'schema.sql'):
                archive.addfile(tarfile.TarInfo(name))
            for revision in revisions:
                data = (revision + '\n').encode()
                info = tarfile.TarInfo('REVISION')
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))
        self.digest = hashlib.sha256(self.release.read_bytes()).hexdigest()
        self.release.with_name('release.sha256').write_text(f'{self.digest}  release.tar.gz\n')

    def send(self, scenario, revision=REVISION, digest=None, **change):
        trace = self.root / 'calls'
        trace.write_text('')
        env = dict(PATH=str(self.root), SCENARIO=scenario, ID=COMMAND, GITHUB_SHA=REVISION,
                   AWS_REGION=REGION, CRAWLER_BUCKET=BUCKET, CRAWLER_INSTANCE_ID=INSTANCE)
        env.update(change)
        result = subprocess.run(['/bin/bash', str(CI / 'send.sh'), str(self.release),
                                 revision, self.digest if digest is None else digest],
                                cwd=self.root, env=env, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode == 0, scenario == 'success', result)
        self.assertNotIn('omitted-output', result.stdout + result.stderr)
        return [line.rstrip('\t').split('\t') for line in trace.read_text().splitlines()]

    def test_one_target_and_only_named_document_parameters(self):
        upload, dispatch, *polls = self.send('success')
        key = f's3://{BUCKET}/stock-news-crawler/{REVISION}/{self.digest}.tar.gz'
        self.assertEqual(upload[:4], ['s3', 'cp', str(self.release), key])
        self.assertEqual(dispatch[:2], ['ssm', 'send-command'])
        self.assertEqual(dispatch[dispatch.index('--instance-ids') + 1], INSTANCE)
        self.assertEqual(dispatch[dispatch.index('--document-name') + 1], 'JayCrawlerUpdate')
        self.assertEqual(json.loads(dispatch[dispatch.index('--parameters') + 1]),
                         dict(Revision=[REVISION], Digest=[self.digest], Bucket=[BUCKET]))
        self.assertEqual(len(polls), 3)
        for poll in polls:
            self.assertEqual(poll[:2], ['ssm', 'get-command-invocation'])
            for option, value in [('--command-id', COMMAND), ('--instance-id', INSTANCE),
                                  ('--plugin-name', 'updateCrawler'), ('--query', '[Status,ResponseCode]')]:
                self.assertEqual(poll[poll.index(option) + 1], value)
        for call in [upload, dispatch, *polls]:
            self.assertEqual(call[call.index('--region') + 1], REGION)

    def test_no_partial_or_unconfirmed_success(self):
        for scenario, count in [('upload', 1), ('dispatch', 2), ('invalid_id', 2),
                                ('failed', 3), ('denied', 3), ('nonzero', 3), ('timeout', 92)]:
            with self.subTest(scenario=scenario):
                self.assertEqual(len(self.send(scenario)), count)

    def test_reject_before_upload(self):
        for change in [dict(CRAWLER_BUCKET='invalid/bucket'), dict(CRAWLER_INSTANCE_ID=INSTANCE + ' ' + INSTANCE),
                       dict(AWS_REGION=''), dict(GITHUB_SHA='a' * 40), dict(revision='x' * 40),
                       dict(digest='bad'), dict(digest='a' * 64)]:
            with self.subTest(change=change):
                self.assertEqual(self.send('reject', **change), [])
        self.release.with_name('release.sha256').write_text('bad')
        self.assertEqual(self.send('reject'), [])
        for markers in [(), (REVISION, REVISION), ('2' * 40,)]:
            self.package(*markers)
            self.assertEqual(self.send('reject'), [])
