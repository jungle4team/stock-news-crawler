"""At-least-once relay. No Kafka dependency is imported by the collectors."""

import argparse
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Event

import psycopg
from kafka import KafkaProducer
from kafka.errors import KafkaError

DELIVERY_TIMEOUT_S = 30
RETRY_DELAY_S = 5
MODES = ('REALTIME', 'BACKFILL')


def publish_one(db, producer, mode=None):
    # --once still claims the oldest event across both topics.
    mode_filter = 'AND processing_mode = %s' if mode is not None else ''
    with db.transaction():
        row = db.execute(
            f"""SELECT event_id,processing_mode,source,document_id,payload
                FROM pipeline.outbox WHERE published_at IS NULL {mode_filter}
                ORDER BY created_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED""",
            (mode,) if mode is not None else (),
        ).fetchone()
        if row is None:
            return False
        event_id, route, source, doc, payload = row
        # Let delivery_timeout_ms finish the batch. A get() timeout leaves it sending.
        producer.send(
            'documents.collected.' + route.lower(),
            key=f'{source}:{doc}'.encode(),
            value=json.dumps(payload, separators=(',', ':')).encode(),
        ).get(timeout=None)
        db.execute(
            """UPDATE pipeline.outbox SET published_at=clock_timestamp()
                      WHERE event_id=%s""",
            (event_id,),
        )
    return True


def _publish_mode(producer, mode, stop):
    # Never share a transaction or retry timer across topics.
    while not stop.is_set():
        try:
            with psycopg.connect(os.environ['NEWS_DATABASE_URL'], autocommit=True) as db:
                while not stop.is_set():
                    if not publish_one(db, producer, mode):
                        stop.wait(1)
        except (KafkaError, psycopg.OperationalError) as exc:
            print(mode, type(exc).__name__, f'retrying in {RETRY_DELAY_S}s', flush=True)
            stop.wait(RETRY_DELAY_S)


def _publish_pending(producer, stop):
    with ThreadPoolExecutor(max_workers=len(MODES)) as pool:
        try:
            workers = [pool.submit(_publish_mode, producer, mode, stop) for mode in MODES]
            # Propagate unexpected worker failures instead of silently losing a topic.
            next(as_completed(workers)).result()
        finally:
            stop.set()


def run(once):
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'].split(','),
                acks='all',
                max_block_ms=10000,
                delivery_timeout_ms=DELIVERY_TIMEOUT_S * 1000,
            )
            break
        except KafkaError as exc:
            if once:
                raise
            print(type(exc).__name__, f'retrying in {RETRY_DELAY_S}s', flush=True)
            time.sleep(RETRY_DELAY_S)
    try:
        if once:
            with psycopg.connect(os.environ['NEWS_DATABASE_URL'], autocommit=True) as db:
                publish_one(db, producer)
        else:
            _publish_pending(producer, Event())
    finally:
        try:
            producer.close(timeout=DELIVERY_TIMEOUT_S + 5)
        except KafkaError as exc:
            if once:
                raise
            print(type(exc).__name__, 'closing producer', flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args()
    try:
        run(args.once)
    except (KafkaError, psycopg.OperationalError) as exc:
        raise SystemExit(type(exc).__name__) from None


if __name__ == '__main__':
    main()
