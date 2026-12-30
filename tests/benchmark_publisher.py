"""Run with TEST_PIPELINE=1 python -m tests.benchmark_publisher. No external endpoints."""
import json
import os
import socket
import subprocess
import time
import unittest
from contextlib import contextmanager

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable

from pipeline import publisher
from tests.pipeline_case import PipelineCase

TOPICS = ['documents.collected.' + mode for mode in ('backfill', 'realtime')]
IMAGE = 'apache/kafka:4.3.2'


@contextmanager
def broker():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    endpoint = f'127.0.0.1:{port}'
    config = dict(
        NODE_ID='1', PROCESS_ROLES='broker,controller',
        LISTENERS='PLAINTEXT://:9092,CONTROLLER://:9093',
        ADVERTISED_LISTENERS='PLAINTEXT://' + endpoint,
        LISTENER_SECURITY_PROTOCOL_MAP='PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT',
        CONTROLLER_LISTENER_NAMES='CONTROLLER', CONTROLLER_QUORUM_VOTERS='1@localhost:9093',
        OFFSETS_TOPIC_REPLICATION_FACTOR='1', NUM_PARTITIONS='3',
    )
    command = ['docker', 'run', '--pull=never', '--rm', '-d', '-p', endpoint + ':9092']
    for key, value in config.items():
        command.extend(['-e', f'KAFKA_{key}={value}'])
    instance = subprocess.check_output(command + [IMAGE], text=True).strip()
    try:
        for _ in range(45):
            time.sleep(1)
            logs = subprocess.check_output(['docker', 'logs', instance], stderr=subprocess.STDOUT)
            if b'Kafka Server started' not in logs:
                continue
            try:
                producer = KafkaProducer(bootstrap_servers=endpoint, acks='all',
                                         api_version_auto_timeout_ms=5000,
                                         delivery_timeout_ms=30000, max_block_ms=10000)
            except NoBrokersAvailable:
                continue
            if producer.config['api_version'] >= (0, 11):
                break
            producer.close()
        else:
            raise TimeoutError('isolated Kafka startup')
        try:
            for topic in TOPICS:
                producer.send(topic, value=b'{}').get(timeout=20)
            yield producer, endpoint
        finally:
            producer.close(timeout=35)
    finally:
        subprocess.run(['docker', 'stop', '--time', '10', instance], check=True,
                       stdout=subprocess.DEVNULL)


def baseline(db, producer):
    # Single-row loop from the pre-batch publisher on main.
    with db.transaction():
        row = db.execute("""SELECT event_id,processing_mode,source,document_id,payload
            FROM pipeline.outbox WHERE published_at IS NULL
            ORDER BY created_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED""").fetchone()
        if not row:
            return 0
        eid, mode, src, doc, payload = row
        producer.send('documents.collected.' + mode.lower(), key=f'{src}:{doc}'.encode(),
                      value=json.dumps(payload, separators=(',', ':')).encode()).get(timeout=None)
        db.execute('UPDATE pipeline.outbox SET published_at=clock_timestamp() WHERE event_id=%s',
                   (eid,))
    return 1


class Benchmark(PipelineCase):
    def trial(self, producer, size):
        self.db.execute('TRUNCATE pipeline.snapshots, pipeline.outbox')
        self.db.execute("""SELECT pipeline.capture('PUBLISHER', n::text,'REALTIME',
            jsonb_build_object('title','demo','publisher','example','content','body',
                'url','https://example.org/'||n,'published_at','2026-01-01T00:00:00Z'),
            CASE WHEN n<=1000 THEN 'BACKFILL' ELSE 'REALTIME' END)
            FROM generate_series(1,1100) n""")
        durations = []
        start = time.monotonic()
        sent = 0
        while sent < 1100:
            t = time.monotonic()
            count = (baseline(self.db, producer) if size == 1 else
                     publisher.publish_batch(self.db, producer, size))
            durations.append((time.monotonic() - t) * 1000)
            self.assertGreater(count, 0)
            sent += count
        elapsed = time.monotonic() - start
        live = self.one("""SELECT percentile_disc(.95) WITHIN GROUP (
            ORDER BY extract(epoch FROM published_at-created_at)*1000)
            FROM pipeline.outbox WHERE processing_mode='REALTIME'""")
        durations.sort()
        print('limit', size, 'events/s', round(sent / elapsed), 'live p95 ms', round(float(live), 2),
              'transaction p95 ms', round(durations[(95 * len(durations) - 1) // 100], 2), flush=True)
        return {str(eid): (mode.lower(), f'{src}:{doc}'.encode(), payload)
                for eid, mode, src, doc, payload in self.db.execute(
                    'SELECT event_id,processing_mode,source,document_id,payload FROM pipeline.outbox'
                    ' WHERE published_at IS NOT NULL')}

    def test_isolated(self):
        with broker() as (producer, endpoint):
            expected = {}
            for sizes in ((1, 8, 32, 128), (128, 32, 8, 1), (32, 1, 128, 8)):
                for size in sizes:
                    expected.update(self.trial(producer, size))
            self.assertEqual(len(expected), 13200)
            consumer = KafkaConsumer(*TOPICS, bootstrap_servers=endpoint, group_id=None,
                                     enable_auto_commit=False, auto_offset_reset='earliest',
                                     consumer_timeout_ms=10000)
            try:
                for item in consumer:
                    payload = json.loads(item.value)
                    if payload:
                        mode, key, original = expected.pop(payload['event_id'])
                        self.assertEqual((item.topic, item.key, payload),
                                         ('documents.collected.' + mode, key, original))
                        if not expected:
                            break
                self.assertEqual(len(expected), 0)
            finally:
                consumer.close()
            for size in (1, publisher.DEFAULT_BATCH):
                idle = publisher.MIN_IDLE_S
                queries = 0
                until = time.monotonic() + 10
                while time.monotonic() < until:
                    count = (baseline(self.db, producer) if size == 1 else
                             publisher.publish_batch(self.db, producer, size))
                    self.assertEqual(count, 0)
                    queries += 1
                    time.sleep(max(0, min(1 if size == 1 else idle, until - time.monotonic())))
                    idle = min(publisher.MAX_IDLE_S, idle * 2)
                # Worst phase of the polling cycle: enqueue just after an empty poll.
                self.live(f'after quiet period {size}')
                start = time.monotonic()
                time.sleep(1 if size == 1 else idle)
                count = (baseline(self.db, producer) if size == 1 else
                         publisher.publish_batch(self.db, producer, size))
                self.assertEqual(count, 1)
                print('limit', size, 'idle selects/10s', queries, 'idle wake ms',
                      round(1000 * (time.monotonic() - start), 2), flush=True)


if __name__ == '__main__':
    if os.environ.get('TEST_PIPELINE') != '1':
        raise SystemExit('set TEST_PIPELINE=1 to use disposable PostgreSQL and Docker Kafka')
    unittest.main()
