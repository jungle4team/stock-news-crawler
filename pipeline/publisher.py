"""At-least-once relay. No Kafka dependency is imported by the collectors."""

import argparse
import json
import os
import time

import psycopg
from kafka import KafkaProducer
from kafka.errors import KafkaError

DELIVERY_TIMEOUT_S = 30


def publish_one(db, producer):
    with db.transaction():
        row = db.execute("""SELECT event_id,processing_mode,source,document_id,payload
            FROM pipeline.outbox WHERE published_at IS NULL
            ORDER BY created_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED""").fetchone()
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


def _publish_pending(producer, once):
    with psycopg.connect(os.environ['NEWS_DATABASE_URL'], autocommit=True) as db:
        while True:
            sent = publish_one(db, producer)
            if once:
                return
            if not sent:
                time.sleep(1)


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
            except (KafkaError, psycopg.OperationalError) as exc:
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
    except (KafkaError, psycopg.OperationalError) as exc:
        raise SystemExit(type(exc).__name__) from None


if __name__ == '__main__':
    main()
