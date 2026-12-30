import json
import os
import unittest
from concurrent.futures import Future, ThreadPoolExecutor
from queue import Queue
from threading import Event
from unittest.mock import Mock, patch

from psycopg.types.json import Jsonb

from tests.pipeline_case import PipelineCase


@unittest.skipUnless(os.getenv('TEST_PIPELINE') == '1', 'requires publisher dependencies')
class PublisherRetryTests(unittest.TestCase):
    def setUp(self):
        from pipeline import publisher

        self.enterContext(
            patch.dict(os.environ, NEWS_DATABASE_URL='test', KAFKA_BOOTSTRAP_SERVERS='test')
        )
        self.enterContext(patch('sys.argv', ['publisher']))
        connect = self.enterContext(patch.object(publisher.psycopg, 'connect'))
        self.db = connect.return_value.__enter__.return_value
        self.factory = self.enterContext(patch.object(publisher, 'KafkaProducer'))
        self.sleep = self.enterContext(patch.object(publisher.time, 'sleep'))
        self.row = ('event-1', 'REALTIME', 'PUBLISHER', '42', {'event_id': 'event-1'})

    def test_reuses_producer_across_lost_acks(self):
        from kafka.errors import KafkaTimeoutError

        from pipeline import publisher

        self.db.execute.return_value.fetchone.side_effect = [self.row] * 3 + [None]
        producer = self.factory.return_value
        get = producer.send.return_value.get
        get.side_effect = [KafkaTimeoutError, KafkaTimeoutError, None]

        def close(timeout):
            # During the outage close() fails in flush(), leaving the sender alive.
            if get.call_count < 3:
                raise KafkaTimeoutError

        producer.close.side_effect = close
        stop = Event()
        with (
            patch.object(publisher, 'MODES', ('REALTIME',)),
            patch.object(publisher, 'Event', return_value=stop),
            patch.object(stop, 'wait', side_effect=[False, False, KeyboardInterrupt]) as wait,
            self.assertRaises(KeyboardInterrupt),
        ):
            publisher.main()

        self.assertEqual([c.args[0] for c in wait.call_args_list], [5, 5, 1])
        self.assertTrue(stop.is_set())
        self.factory.assert_called_once()
        self.assertEqual(self.factory.call_args.kwargs['delivery_timeout_ms'], 30000)
        producer.close.assert_called_once()
        self.assertEqual(producer.send.call_args_list, [producer.send.call_args] * 3)
        self.assertEqual(get.call_count, 3)
        get.assert_called_with(timeout=None)
        updates = [
            call.args[1] for call in self.db.execute.call_args_list
            if call.args[0].startswith('UPDATE pipeline.outbox')
        ]
        self.assertEqual(updates, [(self.row[0],)])

    def test_unexpected_worker_failure_stops_peer_before_producer_close(self):
        from pipeline import publisher

        started, stopped = Event(), Event()

        def work(producer, mode, stop):
            if mode == 'BACKFILL':
                self.assertTrue(started.wait(5))
                raise RuntimeError('worker failed')
            started.set()
            if stop.wait(5):
                stopped.set()

        self.factory.return_value.close.side_effect = lambda timeout: self.assertTrue(stopped.is_set())
        with patch.object(publisher, '_publish_mode', work), self.assertRaisesRegex(
            RuntimeError, 'worker failed'
        ):
            publisher.run(False)
        self.factory.return_value.close.assert_called_once()

    def test_once_fails_even_when_close_times_out(self):
        from kafka.errors import KafkaTimeoutError

        from pipeline import publisher

        self.db.execute.return_value.fetchone.return_value = self.row
        producer = self.factory.return_value
        producer.send.return_value.get.side_effect = KafkaTimeoutError
        producer.close.side_effect = KafkaTimeoutError
        with patch('sys.argv', ['publisher', '--once']), self.assertRaises(SystemExit) as exit_:
            publisher.main()
        self.assertNotIn(exit_.exception.code, (0, None))
        self.assertEqual(self.db.execute.call_count, 1)
        producer.close.assert_called_once()
        self.sleep.assert_not_called()


class PublisherTests(PipelineCase):
    def enqueue_initial(self):
        case = self.samples['news_initial']
        self.db.execute(
            "SELECT pipeline.capture('PUBLISHER','102','REALTIME',%s,'BACKFILL')",
            (Jsonb(case['request']['input']),),
        )
        self.assert_sample('news_initial')

    def test_backfill_outage_and_recovery_with_realtime_traffic(self):
        from kafka.errors import KafkaTimeoutError

        from pipeline import publisher

        self.enqueue_initial()
        self.live('one')
        backfill, live = Queue(), Queue()

        # Control Kafka responses independently, without sleeping to sequence threads.
        def send(topic, *, key, value):
            ack = Future()
            if topic == 'documents.collected.backfill':
                backfill.put((key, value, ack))
            else:
                self.assertEqual(topic, 'documents.collected.realtime')
                live.put(ack)
            return Mock(get=lambda timeout: ack.result(timeout=5))

        stop = Event()
        with (
            patch.dict(os.environ, NEWS_DATABASE_URL=self.dsn),
            patch.object(publisher, 'RETRY_DELAY_S', 0.01),
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            worker = pool.submit(publisher._publish_pending, Mock(send=send), stop)
            try:
                key, value, lost = backfill.get(timeout=5)
                self.assertEqual(key, self.samples['news_initial']['key'].encode())
                self.assertEqual(json.loads(value), self.one(
                    "SELECT payload FROM pipeline.outbox WHERE processing_mode='BACKFILL'"
                ))
                self.live('two')
                live.get(timeout=5).set_result(None)
                second = live.get(timeout=5)  # First live commit precedes the timeout.
                lost.set_exception(KafkaTimeoutError())

                retry_key, retry_value, failed = backfill.get(timeout=5)
                self.assertEqual((retry_key, retry_value), (key, value))
                self.live('three')
                second.set_result(None)
                third = live.get(timeout=5)
                failed.set_exception(KafkaTimeoutError())

                retry_key, retry_value, recovered = backfill.get(timeout=5)
                self.assertEqual((retry_key, retry_value), (key, value))
                counts = dict(self.db.execute(
                    "SELECT processing_mode, count(published_at) FROM pipeline.outbox "
                    "GROUP BY processing_mode"
                ))
                self.assertEqual(counts, {'REALTIME': 2, 'BACKFILL': 0})
                recovered.set_result(None)
                third.set_result(None)
            finally:
                stop.set()
            worker.result(timeout=5)
        self.assertEqual(self.one('SELECT count(published_at) FROM pipeline.outbox'), 4)

    def test_concurrent_publishers_skip_inflight_event(self):
        from pipeline.publisher import publish_one

        self.live()
        self.live('second')
        first, other = Mock(), Mock()
        with self.connect() as peer:
            peer.execute("SET lock_timeout = '1s'")

            def while_waiting(timeout):
                self.assertTrue(publish_one(peer, other, 'REALTIME'))
                self.assertFalse(publish_one(peer, other, 'REALTIME'))
                self.assertEqual(self.one('SELECT count(published_at) FROM pipeline.outbox'), 1)

            first.send.return_value.get.side_effect = while_waiting
            self.assertTrue(publish_one(self.db, first, 'REALTIME'))
        ids = [json.loads(p.send.call_args.kwargs['value'])['event_id'] for p in (first, other)]
        self.assertNotEqual(*ids)
        self.assertEqual(self.one('SELECT count(published_at) FROM pipeline.outbox'), 2)

    def test_delivery_contract(self):
        from pipeline.publisher import publish_one

        # Seed the DB interface directly so the relay has no collector dependencies.
        expected = {}
        for name in ('news_live', 'news_initial', 'dart_original', 'dart_correction'):
            case = self.samples[name]
            event = case['collected']
            ref = event['raw_ref']
            self.db.execute(
                'SELECT pipeline.capture(%s,%s,%s,%s,%s)',
                (
                    ref['source'],
                    ref['document_id'],
                    event['collection_mode'],
                    Jsonb(case['request']['input']),
                    event['processing_mode'],
                ),
            )
            self.assert_sample(name)
            payload = self.db.execute(
                """SELECT payload FROM pipeline.outbox WHERE
                source=%s AND document_id=%s AND document_version=%s""",
                (ref['source'], ref['document_id'], ref['document_version']),
            ).fetchone()[0]
            expected[case['key']] = (
                'documents.collected.' + event['processing_mode'].lower(),
                payload,
            )

        producer = Mock()
        for _ in range(4):
            self.assertTrue(publish_one(self.db, producer))
        self.assertFalse(publish_one(self.db, producer))
        for call in producer.send.call_args_list:
            topic, payload = expected.pop(call.kwargs['key'].decode())
            self.assertEqual(call.args[0], topic)
            self.assertEqual(json.loads(call.kwargs['value']), payload)
        self.assertFalse(expected)

    def test_lost_ack_and_restart(self):
        from pipeline.publisher import publish_one

        self.live()
        producer = Mock()
        producer.send.return_value.get.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            publish_one(self.db, producer)
        self.live('during outage')
        self.assertEqual(self.one('SELECT count(published_at) FROM pipeline.outbox'), 0)
        restarted = Mock()
        with self.connect() as db, db.transaction(force_rollback=True):
            publish_one(db, restarted)
        with self.connect() as db:
            self.assertTrue(publish_one(db, restarted))
            self.assertTrue(publish_one(db, restarted))
            self.assertFalse(publish_one(db, restarted))
        self.assertEqual(restarted.send.call_args_list[:2], [producer.send.call_args] * 2)
        self.assertEqual(self.one('SELECT count(published_at) FROM pipeline.outbox'), 2)

    def test_once_uses_oldest_event_across_modes_and_acks_all(self):
        from pipeline import publisher

        self.enqueue_initial()
        self.live()
        with (
            patch.dict(os.environ, NEWS_DATABASE_URL=self.dsn, KAFKA_BOOTSTRAP_SERVERS='test'),
            patch.object(publisher, 'KafkaProducer') as producer,
        ):
            publisher.run(True)
            self.assertEqual(producer.call_args.kwargs['acks'], 'all')
            producer.return_value.send.assert_called_once()
            self.assertEqual(producer.return_value.send.call_args.args[0],
                             'documents.collected.backfill')
            producer.return_value.send.return_value.get.assert_called_once()
        self.assertEqual(self.one('SELECT count(published_at) FROM pipeline.outbox'), 1)

    def test_dart_route_is_independent_of_collection_history(self):
        from pipeline.publisher import publish_one

        producer = Mock()
        for name, mode in [('dart_correction', 'REALTIME'), ('dart_original', 'BACKFILL')]:
            case = self.samples[name]
            doc = case['collected']['raw_ref']['document_id']
            # Both archives were collected live. An initial import uses the backfill topic.
            self.db.execute(
                "SELECT pipeline.capture('DART', %s, 'REALTIME', %s, %s)",
                (doc, Jsonb(case['request']['input']), mode),
            )
            self.assertTrue(publish_one(self.db, producer))
            call = producer.send.call_args
            self.assertEqual(call.args[0], 'documents.collected.' + mode.lower())
            self.assertEqual(call.kwargs['key'], case['key'].encode())
            payload = json.loads(call.kwargs['value'])
            self.validator.validate(payload)
            self.assertEqual(payload['collection_mode'], 'REALTIME')
            self.assertEqual(payload['processing_mode'], mode)
        self.assertFalse(publish_one(self.db, producer))
