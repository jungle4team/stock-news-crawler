"""At-least-once relay. No Kafka dependency is imported by the collectors."""

import argparse
import json
import os
import time

import psycopg
from kafka import KafkaProducer
from kafka.errors import KafkaError

DELIVERY_TIMEOUT_S = 30
DEFAULT_BATCH = 32
MIN_IDLE_S = 0.5
MAX_IDLE_S = 3.0


def publish_batch(db, producer, limit):
    """Queue bounded sends while retaining the row locks until the acknowledgements."""
    if not 1 <= limit <= 256:
        raise ValueError('batch size must be between 1 and 256')
    error = None
    with db.transaction():
        rows = db.execute(
            """SELECT event_id,processing_mode,source,document_id,payload
               FROM pipeline.outbox WHERE published_at IS NULL
               ORDER BY created_at,event_id LIMIT %s FOR UPDATE SKIP LOCKED""",
            (limit,),
        ).fetchall()
        pending = []
        for event_id, route, source, doc, payload in rows:
            try:
                future = producer.send(
                    'documents.collected.' + route.lower(),
                    key=f'{source}:{doc}'.encode(),
                    value=json.dumps(payload, separators=(',', ':')).encode(),
                )
            except (KafkaError, TimeoutError) as exc:
                # A synchronous failure can already cost max_block_ms. Leave
                # unsent rows pending and settle the sends already in flight.
                error = exc
                break
            pending.append((event_id, future))

        confirmed = []
        for event_id, future in pending:
            try:
                future.get(timeout=None)  # Wait for delivery_timeout_ms, not a second timer.
            except (KafkaError, TimeoutError) as exc:
                error = exc
            else:
                confirmed.append(event_id)
        if confirmed:
            db.execute(
                """UPDATE pipeline.outbox SET published_at=clock_timestamp()
                   WHERE event_id=ANY(%s::uuid[])""",
                (confirmed,),
            )
    # Signal the retry delay only after the successful subset has committed.
    if error is not None:
        raise error
    return len(confirmed)


def publish_one(db, producer):
    return bool(publish_batch(db, producer, 1))


def _publish_pending(producer, once):
    limit = 1 if once else int(os.environ.get('PUBLISHER_BATCH_SIZE', DEFAULT_BATCH))
    idle = MIN_IDLE_S
    with psycopg.connect(os.environ['NEWS_DATABASE_URL'], autocommit=True) as db:
        while True:
            sent = publish_batch(db, producer, limit)
            if once:
                return
            if sent:
                idle = MIN_IDLE_S
            else:
                time.sleep(idle)
                idle = min(MAX_IDLE_S, idle * 2)


def run(once):
    producer = None
    try:
        while True:
            try:
                if producer is None:
                    producer = KafkaProducer(
                        bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'].split(','),
                        acks='all',
                        max_block_ms=10000,
                        delivery_timeout_ms=DELIVERY_TIMEOUT_S * 1000,
                    )
                return _publish_pending(producer, once)
            except (KafkaError, TimeoutError, psycopg.OperationalError) as exc:
                if once:
                    raise
                print(type(exc).__name__, 'retrying in 5s', flush=True)
                time.sleep(5)
    finally:
        if producer is not None:
            # An interrupt can arrive while a delivery is still in progress.
            try:
                producer.close(timeout=DELIVERY_TIMEOUT_S + 5)
            except KafkaError as exc:
                if once:
                    raise
                # The continuous loop only exits on an exception. Preserve it.
                print(type(exc).__name__, 'closing producer', flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args()
    try:
        run(args.once)
    except (KafkaError, TimeoutError, psycopg.OperationalError) as exc:
        raise SystemExit(type(exc).__name__) from None


if __name__ == '__main__':
    main()
