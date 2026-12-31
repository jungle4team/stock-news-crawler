import json
import os
import unittest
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
            self.publisher.publish_batch(self.db, producer, 5, 'REALTIME')
        self.assertEqual(self.pending(), before[1::2])
        restarted = Mock()
        with self.connect() as db:
            self.assertEqual(self.publisher.publish_batch(db, restarted, 5, 'REALTIME'), 2)
        self.assertEqual(restarted.send.call_args_list, producer.send.call_args_list[1::2])
        self.assertEqual(self.pending(), [])

    def test_synchronous_failure_stops_claim_and_settles_pending(self):
        from kafka.errors import KafkaTimeoutError

        before = self.pending()
        producer = Mock()
        producer.send.side_effect = [Mock(), KafkaTimeoutError]
        with self.assertRaises(KafkaTimeoutError):
            self.publisher.publish_batch(self.db, producer, 5, 'REALTIME')
        self.assertEqual(self.pending(), before[1:])

    def test_rollback_before_commit_replays_all_and_skips_locked_rows(self):
        before = self.pending()
        first, peer = Mock(), Mock()
        with self.connect() as db, db.transaction(force_rollback=True):
            self.assertEqual(self.publisher.publish_batch(db, first, 3, 'REALTIME'), 3)
            self.assertEqual(self.publisher.publish_batch(self.db, peer, 3, 'REALTIME'), 2)
            self.assertEqual(self.publisher.publish_batch(self.db, peer, 3, 'REALTIME'), 0)
        self.assertEqual(self.pending(), before[:3])
        restarted = Mock()
        self.assertEqual(self.publisher.publish_batch(self.db, restarted, 3, 'REALTIME'), 3)
        self.assertEqual(restarted.send.call_args_list, first.send.call_args_list)
        sent = restarted.send.call_args_list + peer.send.call_args_list
        self.assertEqual([json.loads(c.kwargs['value'])['event_id'] for c in sent], before)
        self.assertEqual(self.pending(), [])

    def test_bounds(self):
        for n in (0, 257):
            with self.assertRaises(ValueError):
                self.publisher.publish_batch(self.db, Mock(), n, 'REALTIME')
        with self.assertRaises(ValueError):
            self.publisher.publish_batch(self.db, Mock(), 2, None)
        self.assertEqual(len(self.pending()), 5)


@unittest.skipUnless(os.getenv('TEST_PIPELINE') == '1', 'requires publisher dependencies')
class SettingsTests(unittest.TestCase):
    def setUp(self):
        from pipeline import publisher

        self.publisher = publisher
        self.enterContext(patch.dict(
            os.environ, clear=True, NEWS_DATABASE_URL='test', KAFKA_BOOTSTRAP_SERVERS='test',
        ))

    def test_defaults_and_batch_precedence(self):
        settings = self.publisher._mode_settings
        self.assertEqual(settings('REALTIME'), self.publisher.ModeSettings(8, 0.5, 1))
        self.assertEqual(settings('BACKFILL'), self.publisher.ModeSettings(32, 0.5, 3))
        os.environ.update(PUBLISHER_BATCH_SIZE='19', PUBLISHER_REALTIME_BATCH_SIZE='1')
        self.assertEqual(settings('REALTIME').batch_size, 1)
        self.assertEqual(settings('BACKFILL').batch_size, 19)
        os.environ.update(PUBLISHER_BACKFILL_BATCH_SIZE='256', PUBLISHER_BATCH_SIZE='unused')
        self.assertEqual(settings('BACKFILL').batch_size, 256)
        self.assertEqual(settings('REALTIME').batch_size, 1)

    def test_short_maximum_caps_implicit_minimum_only_for_that_mode(self):
        os.environ['PUBLISHER_REALTIME_MAX_IDLE_S'] = '0.1'
        settings = self.publisher._mode_settings
        self.assertEqual(settings('REALTIME'), self.publisher.ModeSettings(8, 0.1, 0.1))
        self.assertEqual(settings('BACKFILL'), self.publisher.DEFAULTS['BACKFILL'])

    def test_invalid_settings_fail_before_either_worker_starts(self):
        invalid = (
            ('PUBLISHER_BATCH_SIZE', '0'),
            ('PUBLISHER_REALTIME_BATCH_SIZE', '257'),
            ('PUBLISHER_BACKFILL_BATCH_SIZE', '1.5'),
            ('PUBLISHER_REALTIME_MIN_IDLE_S', '0'),
            ('PUBLISHER_REALTIME_MAX_IDLE_S', '-1'),
            ('PUBLISHER_BACKFILL_MAX_IDLE_S', 'nan'),
            ('PUBLISHER_REALTIME_MIN_IDLE_S', 'inf'),
            ('PUBLISHER_BACKFILL_MAX_IDLE_S', '1e100'),
            ('PUBLISHER_BACKFILL_MIN_IDLE_S', '4'),
            ('PUBLISHER_BACKFILL_MAX_IDLE_S', 'invalid'),
        )
        with patch.object(self.publisher, 'Thread', side_effect=AssertionError) as thread:
            for name, value in invalid:
                with (
                    self.subTest(name=name, value=value),
                    patch.dict(os.environ, {name: value}),
                    self.assertRaisesRegex(SystemExit, name),
                ):
                    self.publisher.run(False)
            thread.assert_not_called()

    def test_polling_resets_after_activity_per_mode(self):
        os.environ.update(
            PUBLISHER_REALTIME_BATCH_SIZE='2', PUBLISHER_BACKFILL_BATCH_SIZE='17',
            PUBLISHER_REALTIME_MIN_IDLE_S='0.1', PUBLISHER_REALTIME_MAX_IDLE_S='0.3',
            PUBLISHER_BACKFILL_MIN_IDLE_S='1', PUBLISHER_BACKFILL_MAX_IDLE_S='5',
        )
        for mode, size, delays in (
            ('REALTIME', 2, [0.1, 0.2, 0.3, 0.3, 0.3, 0.1]),
            ('BACKFILL', 17, [1, 2, 4, 5, 5, 1]),
        ):
            stop = Event()
            with (
                self.subTest(mode=mode),
                patch.object(self.publisher.psycopg, 'connect'),
                patch.object(self.publisher, 'publish_batch', side_effect=[0] * 5 + [1, 0]) as send,
                patch.object(stop, 'wait', side_effect=[False] * 5 + [KeyboardInterrupt]) as wait,
                self.assertRaises(KeyboardInterrupt),
            ):
                settings = self.publisher._mode_settings(mode)
                self.publisher._publish_mode(Mock(), mode, stop, {}, settings)
            self.assertEqual([c.args[0] for c in wait.call_args_list], delays)
            self.assertEqual([c.args[2:] for c in send.call_args_list], [(size, mode)] * 7)
