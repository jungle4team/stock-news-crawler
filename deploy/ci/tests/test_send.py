"""Run send.sh against a private PATH with no AWS executable or credentials."""
import hashlib
import io
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest


CI = Path(__file__).resolve().parents[1]
REVISION = '1f' * 20
INSTANCE = 'i-0123456789abcdef0'
REGION = 'ap-northeast-2'
REPO = f'123456789012.dkr.ecr.{REGION}.amazonaws.com/team/crawler'
MANIFEST = 'sha256:' + '12' * 32
TAG = 'jaycheck0123456789abcdef-worker:local'
COMMAND = '12345678-1234-1234-1234-123456789abc'
AWS = r'''#!/bin/bash
set -eu
printf '%s\t' "$@" >>calls
printf '\n' >>calls
case "$2" in
  get-login-password)
    [[ $SCENARIO != auth ]] || exit 1
    echo omitted-token ;;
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


DOCKER = r'''#!/bin/bash
set -eu
if [[ $1 == --config ]]; then
  [[ -d $2 ]]
  auth=$2
  shift 2
fi
printf '%s\t' "$@" >>docker-calls
printf '\n' >>docker-calls
case "$1 $2" in
  'image load')
    [[ $SCENARIO != wrong_tag ]] || { echo 'Loaded image: wrong:tag'; exit 0; }
    echo "Loaded image: $TAG" ;;
  'image inspect')
    [[ $SCENARIO != wrong_image ]] || { echo wrong; exit 0; }
    echo "$GITHUB_SHA $BOOTSTRAP" ;;
  'login --username')
    read -r token
    [[ $token == omitted-token && $4 == --password-stdin && $SCENARIO != login ]] || exit 1
    : >"$auth/config.json" ;;
  'image tag') ;;
  'image push')
    [[ -e $auth/config.json && $SCENARIO != upload ]] || exit 1
    [[ $SCENARIO != bad_digest ]] || { echo 'digest: sha256:abc'; exit 0; }
    echo "tag: digest: $MANIFEST size: 2048" ;;
  *) exit 2 ;;
esac
'''


class SendTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        (self.root / 'python3').symlink_to(sys.executable)
        for command in ('mktemp', 'rm', 'rmdir'):
            (self.root / command).symlink_to(shutil.which(command))
        for name, content in [('docker', DOCKER), ('aws', AWS), ('sleep', '#!/bin/bash\nexit 0\n')]:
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
        self.bootstrap = hashlib.sha256(self.release.read_bytes()).hexdigest()
        self.release.with_name('release.sha256').write_text(f'{self.bootstrap}  release.tar.gz\n')
        self.release.with_name('worker.tar.gz').write_bytes(b'worker image')
        image = hashlib.sha256(b'worker image')
        self.release.with_name('worker.sha256').write_text(f'{image.hexdigest()}  worker.tar.gz\n')
        self.digest = hashlib.sha256(bytes.fromhex(self.bootstrap) + image.digest()).hexdigest()

    def send(self, scenario, revision=REVISION, digest=None, mode='deploy', **change):
        trace = self.root / 'calls'
        trace.write_text('')
        docker = self.root / 'docker-calls'
        docker.write_text('')
        env = dict(PATH=str(self.root), TMPDIR=str(self.root), SCENARIO=scenario, ID=COMMAND,
                   BOOTSTRAP=self.bootstrap, MANIFEST=MANIFEST, TAG=TAG, GITHUB_SHA=REVISION,
                   GITHUB_RUN_ID='123', GITHUB_RUN_ATTEMPT='2', AWS_REGION=REGION,
                   CRAWLER_ECR_REPOSITORY=REPO, CRAWLER_INSTANCE_ID=INSTANCE,
                   GITHUB_STEP_SUMMARY=str(self.root / 'summary'))
        env.update(change)
        result = subprocess.run(['/bin/bash', str(CI / 'send.sh'), str(self.release.parent),
                                 revision, self.digest if digest is None else digest, mode],
                                cwd=self.root, env=env, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode == 0, scenario == 'success', result)
        self.assertNotIn('omitted-', result.stdout + result.stderr + docker.read_text())
        self.assertFalse(list(self.root.glob('*/config.json')))
        self.docker = [line.rstrip('\t').split('\t') for line in docker.read_text().splitlines()]
        return [line.rstrip('\t').split('\t') for line in trace.read_text().splitlines()]

    def test_publish_only_without_instance(self):
        self.assertEqual(self.send('success', mode='publish', CRAWLER_INSTANCE_ID=''),
                         [['ecr', 'get-login-password', '--region', REGION]])
        self.assertIn(f'{REPO}@{MANIFEST}', (self.root / 'summary').read_text())
        load, inspect, login, tag, push = self.docker
        self.assertEqual(load, ['image', 'load', '--input', str(self.release.with_name('worker.tar.gz'))])
        self.assertEqual(inspect[-1], TAG)
        self.assertEqual(login, ['login', '--username', 'AWS', '--password-stdin', REPO.split('/')[0]])
        self.assertEqual(tag, ['image', 'tag', TAG, f'{REPO}:{REVISION}-123-2'])
        self.assertEqual(push, ['image', 'push', tag[-1]])

    def test_one_target_and_only_named_document_parameters(self):
        auth, dispatch, *polls = self.send('success')
        self.assertEqual(auth[:2], ['ecr', 'get-login-password'])
        self.assertEqual(dispatch[:2], ['ssm', 'send-command'])
        self.assertEqual(dispatch[dispatch.index('--instance-ids') + 1], INSTANCE)
        self.assertEqual(dispatch[dispatch.index('--document-name') + 1], 'JayCrawlerUpdate')
        self.assertEqual(json.loads(dispatch[dispatch.index('--parameters') + 1]),
                         dict(Revision=[REVISION], ImageDigest=[MANIFEST]))
        self.assertEqual(len(polls), 3)
        for poll in polls:
            self.assertEqual(poll[:2], ['ssm', 'get-command-invocation'])
            for option, value in [('--command-id', COMMAND), ('--instance-id', INSTANCE),
                                  ('--plugin-name', 'updateCrawler'), ('--query', '[Status,ResponseCode]')]:
                self.assertEqual(poll[poll.index(option) + 1], value)
        for call in [auth, dispatch, *polls]:
            self.assertEqual(call[call.index('--region') + 1], REGION)

    def test_no_partial_or_unconfirmed_success(self):
        for scenario, count in [('wrong_tag', 0), ('wrong_image', 0), ('auth', 1), ('login', 1),
                                ('upload', 1), ('bad_digest', 1), ('dispatch', 2), ('invalid_id', 2),
                                ('failed', 3), ('denied', 3), ('nonzero', 3), ('timeout', 92)]:
            with self.subTest(scenario=scenario):
                self.assertEqual(len(self.send(scenario)), count)

    def test_reject_before_upload(self):
        for change in [dict(CRAWLER_ECR_REPOSITORY='invalid/repo'), dict(mode='verify'),
                       dict(CRAWLER_ECR_REPOSITORY=REPO + ':latest'), dict(AWS_REGION='us-east-1'),
                       dict(GITHUB_RUN_ID='oops'), dict(CRAWLER_INSTANCE_ID=INSTANCE + ' ' + INSTANCE),
                       dict(AWS_REGION=''), dict(GITHUB_SHA='a' * 40), dict(revision='x' * 40),
                       dict(digest='bad'), dict(digest='a' * 64)]:
            with self.subTest(change=change):
                self.assertEqual(self.send('reject', **change), [])
                self.assertEqual(self.docker, [])
        self.release.with_name('worker.tar.gz').write_bytes(b'changed')
        self.assertEqual(self.send('reject'), [])
        self.assertEqual(self.docker, [])
        self.package(REVISION)
        self.release.with_name('release.sha256').write_text('bad')
        self.assertEqual(self.send('reject'), [])
        for markers in [(), (REVISION, REVISION), ('2' * 40,)]:
            self.package(*markers)
            self.assertEqual(self.send('reject'), [])
