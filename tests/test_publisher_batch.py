import json
import os
from threading import Event
from unittest.mock import Mock, patch

from tests.pipeline_case import PipelineCase


class BatchTests(PipelineCase):
    def setUp(self):
        super().setUp()
        from pipeline import publisher

        self.publisher = publisher
        for i in range(5):
            self.live(str(i))

    def pending(self):
        return [str(row[0]) for row in self.db.execute(
            'SELECT event_id FROM pipeline.outbox WHERE published_at IS NULL ORDER BY document_version'
        )]

    def test_partial_acks_and_lost_reply(self):
        from kafka.errors import KafkaTimeoutError

        before = self.pending()
        futures = [Mock() for _ in range(5)]
        producer = Mock()
        producer.send.side_effect = futures
        futures[0].get.side_effect = lambda timeout: self.assertEqual(producer.send.call_count, 5)
        futures[1].get.side_effect = KafkaTimeoutError
        futures[3].get.side_effect = TimeoutError
        with self.assertRaises((KafkaTimeoutError, TimeoutError)):
            self.publisher.publish_batch(self.db, producer, 5)
        self.assertEqual(self.pending(), before[1::2])
        restarted = Mock()
        with self.connect() as db:
            self.assertEqual(self.publisher.publish_batch(db, restarted, 5), 2)
        self.assertEqual(restarted.send.call_args_list, producer.send.call_args_list[1::2])
        self.assertEqual(self.pending(), [])

    def test_synchronous_failure_stops_claim_and_settles_pending(self):
        from kafka.errors import KafkaTimeoutError

        before = self.pending()
        producer = Mock()
        producer.send.side_effect = [Mock(), KafkaTimeoutError]
        with self.assertRaises(KafkaTimeoutError):
            self.publisher.publish_batch(self.db, producer, 5)
        self.assertEqual(self.pending(), before[1:])

    def test_rollback_before_commit_replays_all_and_skips_locked_rows(self):
        before = self.pending()
        first, peer = Mock(), Mock()
        with self.connect() as db, db.transaction(force_rollback=True):
            self.assertEqual(self.publisher.publish_batch(db, first, 3), 3)
            self.assertEqual(self.publisher.publish_batch(self.db, peer, 3), 2)
            self.assertEqual(self.publisher.publish_batch(self.db, peer, 3), 0)
        self.assertEqual(self.pending(), before[:3])
        restarted = Mock()
        self.assertEqual(self.publisher.publish_batch(self.db, restarted, 3), 3)
        self.assertEqual(restarted.send.call_args_list, first.send.call_args_list)
        sent = restarted.send.call_args_list + peer.send.call_args_list
        self.assertEqual([json.loads(c.kwargs['value'])['event_id'] for c in sent], before)
        self.assertEqual(self.pending(), [])

    def test_polling_resets_after_activity(self):
        stop = Event()
        with (
            patch.dict(os.environ, NEWS_DATABASE_URL=self.dsn),
            patch.object(self.publisher, 'publish_batch', side_effect=[0, 0, 0, 0, 0, 1, 0]),
            patch.object(stop, 'wait', side_effect=[None] * 5 + [KeyboardInterrupt]) as wait,
            self.assertRaises(KeyboardInterrupt),
        ):
            self.publisher._publish_mode(Mock(), 'BACKFILL', stop, {}, 8)
        self.assertEqual([c.args[0] for c in wait.call_args_list], [0.5, 1, 2, 3, 3, 0.5])

    def test_bounds(self):
        for n in (0, 257):
            with self.assertRaises(ValueError):
                self.publisher.publish_batch(self.db, Mock(), n)
        self.assertEqual(len(self.pending()), 5)
