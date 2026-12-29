import json
import os
from unittest.mock import Mock, patch

from psycopg.types.json import Jsonb

from tests.pipeline_case import PipelineCase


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
