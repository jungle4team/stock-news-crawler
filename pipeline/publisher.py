"""At-least-once relay. No Kafka dependency is imported by the collectors."""

import argparse
import json
import os
import time

import psycopg
from kafka import KafkaProducer
from kafka.errors import KafkaError


def publish_one(db, producer):
    with db.transaction():
        row = db.execute("""SELECT event_id,processing_mode,source,document_id,payload
            FROM pipeline.outbox WHERE published_at IS NULL
            ORDER BY created_at,event_id LIMIT 1 FOR UPDATE SKIP LOCKED""").fetchone()
        if row is None:
            return False
        event_id, route, source, doc, payload = row
        producer.send(
            'documents.collected.' + route.lower(),
            key=f'{source}:{doc}'.encode(),
            value=json.dumps(payload, separators=(',', ':')).encode(),
        ).get(timeout=30)
        db.execute(
            """UPDATE pipeline.outbox SET published_at=clock_timestamp()
                      WHERE event_id=%s""",
            (event_id,),
        )
    return True


def run(once):
    with psycopg.connect(os.environ['NEWS_DATABASE_URL'], autocommit=True) as db:
        producer = KafkaProducer(
            bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'].split(','),
            acks='all',
            max_block_ms=10000,
        )
        try:
            while True:
                sent = publish_one(db, producer)
                if once:
                    return
                if not sent:
                    time.sleep(1)
        finally:
            producer.close(timeout=5)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--once', action='store_true')
    args = parser.parse_args()
    while True:
        try:
            return run(args.once)
        except (KafkaError, psycopg.OperationalError) as exc:
            if args.once:
                raise SystemExit(type(exc).__name__) from None
            print(type(exc).__name__, 'retrying in 5s', flush=True)
            time.sleep(5)


if __name__ == '__main__':
    main()
