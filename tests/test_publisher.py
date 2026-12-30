import json
import os
import unittest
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

        self.db.execute.return_value.fetchall.side_effect = [[self.row]] * 3 + [[]]
        producer = self.factory.return_value
        get = producer.send.return_value.get
        get.side_effect = [KafkaTimeoutError, KafkaTimeoutError, None]

        def close(timeout):
            # During the outage close() fails in flush(), leaving the sender alive.
            if get.call_count < 3:
                raise KafkaTimeoutError

        producer.close.side_effect = close
        self.sleep.side_effect = [None, None, KeyboardInterrupt]
        with self.assertRaises(KeyboardInterrupt):
            publisher.main()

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
        self.assertEqual(updates, [([self.row[0]],)])

    def test_once_fails_even_when_close_times_out(self):
        from kafka.errors import KafkaTimeoutError
        from pipeline import publisher

        self.db.execute.return_value.fetchall.return_value = [self.row]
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

    def test_publisher_configuration(self):
        from pipeline import publisher

        self.live()
        with (
            patch.dict(os.environ, NEWS_DATABASE_URL=self.dsn, KAFKA_BOOTSTRAP_SERVERS='test'),
            patch.object(publisher, 'KafkaProducer') as producer,
        ):
            publisher.run(True)
            self.assertEqual(producer.call_args.kwargs['acks'], 'all')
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
