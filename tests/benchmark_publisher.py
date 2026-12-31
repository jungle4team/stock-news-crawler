"""Run with TEST_PIPELINE=1 python -m tests.benchmark_publisher. No external endpoints."""
import json
import os
import socket
import subprocess
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from statistics import median
from threading import Barrier, Event
from unittest.mock import patch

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
    config = {
        'NODE_ID': '1',
        'PROCESS_ROLES': 'broker,controller',
        'LISTENERS': 'PLAINTEXT://:9092,CONTROLLER://:9093',
        'ADVERTISED_LISTENERS': 'PLAINTEXT://' + endpoint,
        'LISTENER_SECURITY_PROTOCOL_MAP': 'PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT',
        'CONTROLLER_LISTENER_NAMES': 'CONTROLLER',
        'CONTROLLER_QUORUM_VOTERS': '1@localhost:9093',
        'OFFSETS_TOPIC_REPLICATION_FACTOR': '1',
        'NUM_PARTITIONS': '3',
    }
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
        finally:
            producer.close(timeout=35)
        yield endpoint
    finally:
        subprocess.run(['docker', 'stop', '--time', '10', instance], check=True,
                       stdout=subprocess.DEVNULL)


def baseline(db, producer, mode):
    # Single-row transaction on main after #38, with one producer per mode.
    with db.transaction():
        row = db.execute("""SELECT event_id,processing_mode,source,document_id,payload
            FROM pipeline.outbox WHERE published_at IS NULL AND processing_mode=%s
            ORDER BY created_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED""", (mode,)).fetchone()
        if not row:
            return 0
        eid, route, src, doc, payload = row
        producer.send('documents.collected.' + route.lower(), key=f'{src}:{doc}'.encode(),
                      value=json.dumps(payload, separators=(',', ':')).encode()).get(timeout=None)
        db.execute('UPDATE pipeline.outbox SET published_at=clock_timestamp() WHERE event_id=%s',
                   (eid,))
    return 1


def p95(values):
    return sorted(values)[(95 * len(values) - 1) // 100]


class Benchmark(PipelineCase):
    def records(self, count):
        rows = self.db.execute("""
            SELECT o.event_id,o.processing_mode,o.source,o.document_id,o.payload
            FROM pipeline.outbox o JOIN pipeline.document_versions
            USING (source,document_id,document_version)
            WHERE o.published_at IS NOT NULL""").fetchall()
        self.assertEqual(len(rows), count)
        return {str(eid): ('documents.collected.' + mode.lower(), f'{src}:{doc}'.encode(), payload)
                for eid, mode, src, doc, payload in rows}

    def trial(self, pool, producers, sizes):
        self.db.execute('TRUNCATE pipeline.snapshots, pipeline.outbox')
        self.db.execute("""SELECT pipeline.capture('PUBLISHER', n::text,'REALTIME',
            jsonb_build_object('title','demo','publisher','example','content','body',
                'url','https://example.org/'||n,'published_at','2026-01-01T00:00:00Z'),
            CASE WHEN n<=1000 THEN 'BACKFILL' ELSE 'REALTIME' END)
            FROM generate_series(1,1100) n""")
        ready = Barrier(2, timeout=10)

        def drain(mode, size, remaining):
            producer = producers[mode]
            durations = []
            with self.connect() as db:
                ready.wait()
                start = time.monotonic()
                while remaining:
                    t = time.monotonic()
                    sent = (baseline(db, producer, mode) if sizes == (1, 1) else
                            publisher.publish_batch(db, producer, size, mode))
                    durations.append((time.monotonic() - t) * 1000)
                    self.assertEqual(sent, min(size, remaining))
                    remaining -= sent
                return start, time.monotonic(), p95(durations)

        live = pool.submit(drain, 'REALTIME', sizes[0], 100)
        backfill = pool.submit(drain, 'BACKFILL', sizes[1], 1000)
        t0, t1, live_tx = live.result()
        t2, t3, backfill_tx = backfill.result()
        elapsed = max(t1, t3) - min(t0, t2)
        lag = self.one("""SELECT percentile_disc(.95) WITHIN GROUP (
            ORDER BY extract(epoch FROM published_at-created_at)*1000)
            FROM pipeline.outbox WHERE processing_mode='REALTIME'""")
        metrics = (round(1100 / elapsed), round(float(lag), 2),
                   round(live_tx, 2), round(backfill_tx, 2))
        print('sizes', sizes, 'events/s, live p95 ms, tx p95 ms (live, backfill)', metrics,
              flush=True)
        return metrics

    def idle_trial(self, pool, producers, *, original):
        # Count actual queries in each worker. Inject a row right after the first
        # empty SELECT past 10s so that the next poll pays the entire idle delay.
        self.db.execute('TRUNCATE pipeline.snapshots, pipeline.outbox')
        stops = {mode: Event() for mode in publisher.MODES}
        queries = dict.fromkeys(publisher.MODES, 0)
        deadlines = {}
        publish = publisher.publish_batch

        def measure(db, producer, size, mode):
            now = time.monotonic()
            deadline = deadlines.setdefault(mode, now + 10)
            sent = (baseline(db, producer, mode) if original else
                    publish(db, producer, size, mode))
            if sent:
                stops[mode].set()
            elif now < deadline:
                queries[mode] += 1
            else:
                self.assertLess(now, deadline + 5, 'idle worker failed to wake')
                doc = '1' if mode == 'REALTIME' else '2'
                db.execute("""SELECT pipeline.capture('PUBLISHER', %s, 'REALTIME',
                    jsonb_build_object('title','demo','publisher','example','content','body',
                    'url','https://example.org/idle','published_at','2026-01-01T00:00:00Z'), %s)""",
                           (doc, mode))
            return sent

        with patch.object(publisher, 'publish_batch', measure):
            workers = []
            for mode in publisher.MODES:
                settings = publisher.ModeSettings(1, 1, 1) if original else publisher.DEFAULTS[mode]
                workers.append(pool.submit(publisher._publish_mode, producers[mode], mode,
                                           stops[mode], {}, settings))
            for worker in workers:
                worker.result()
        wake = dict(self.db.execute("""SELECT processing_mode,
            round(extract(epoch FROM published_at-created_at)*1000, 2)::float
            FROM pipeline.outbox"""))
        print('main' if original else 'default', 'idle selects/10s', queries, 'wake ms', wake,
              flush=True)

    def verify(self, endpoint, expected):
        consumer = KafkaConsumer(*TOPICS, bootstrap_servers=endpoint, group_id=None,
                                 enable_auto_commit=False, auto_offset_reset='earliest',
                                 consumer_timeout_ms=5000)
        try:
            for item in consumer:
                if item.value == b'{}':  # Topic creation and connection warm-up.
                    continue
                payload = json.loads(item.value)
                self.assertEqual((item.topic, item.key, payload), expected.pop(payload['event_id']))
            self.assertEqual(len(expected), 0)
        finally:
            consumer.close()

    def test_isolated(self):
        with (
            broker() as endpoint,
            patch.dict(os.environ, NEWS_DATABASE_URL=self.dsn, KAFKA_BOOTSTRAP_SERVERS=endpoint),
            ExitStack() as stack,
            ThreadPoolExecutor(max_workers=2) as pool,
        ):
            producers = {}
            for mode in publisher.MODES:
                producer = publisher._new_producer(mode)
                stack.callback(producer.close, timeout=35)
                producer.send('documents.collected.' + mode.lower(), value=b'{}').get(timeout=20)
                producers[mode] = producer

            default = (publisher.DEFAULTS['REALTIME'].batch_size,
                       publisher.DEFAULTS['BACKFILL'].batch_size)
            cases = [(1, 1), (1, 32), (8, 8), default, (8, 128), (32, 32)]
            results = {pair: [] for pair in cases}
            expected = {}
            for order in (cases, cases[::-1], cases[3:] + cases[:3]):
                for pair in order:
                    results[pair].append(self.trial(pool, producers, pair))
                    expected.update(self.records(1100))
            for pair, trials in results.items():
                print('median', pair, tuple(map(median, zip(*trials))), flush=True)
            for original in (True, False):
                self.idle_trial(pool, producers, original=original)
                expected.update(self.records(2))
            self.assertEqual(len(expected), 1100 * len(cases) * 3 + 4)
            print('checking', len(expected), 'events', flush=True)
            self.verify(endpoint, expected)


if __name__ == '__main__':
    if os.environ.get('TEST_PIPELINE') != '1':
        raise SystemExit('set TEST_PIPELINE=1 to use disposable PostgreSQL and Docker Kafka')
    unittest.main()
