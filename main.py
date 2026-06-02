#!/usr/bin/env python3
"""
Usage:
  python main.py <topic> producer
  python main.py <topic> consumer

Env vars:
  KAFKA_BROKERS
  KAFKA_USERNAME
  KAFKA_PASSWORD
  CONSUMER_GROUP        (consumer only)
  PRODUCE_INTERVAL_MS   (producer only, default: 1000)
  CONSUME_SLEEP_MS      (consumer only, default: 0)
"""

import os
import time
import uuid
import argparse
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException, Producer


BROKERS = os.environ["KAFKA_BROKERS"]
USERNAME = os.environ["KAFKA_USERNAME"]
PASSWORD = os.environ["KAFKA_PASSWORD"]

BASE_CONFIG = {
    "bootstrap.servers": BROKERS,
    "security.protocol": "SASL_SSL",
    "sasl.mechanism": "SCRAM-SHA-256",
    "sasl.username": USERNAME,
    "sasl.password": PASSWORD,
    "ssl.endpoint.identification.algorithm": "none",
    "enable.ssl.certificate.verification": False,
}


def delivery_report(err, msg):
    if err:
        print(f"[producer] delivery failed: {err}")
    else:
        print(f"[producer] delivered key={msg.key().decode()} to {msg.topic()}[{msg.partition()}] offset={msg.offset()}")


def run_producer(topic: str) -> None:
    interval = float(os.environ.get("PRODUCE_INTERVAL_MS", "1000")) / 1000
    config = {**BASE_CONFIG, "enable.idempotence": True, "acks": "all"}
    producer = Producer(config)

    print(f"[producer] producing to '{topic}' every {interval * 1000:.0f}ms (ctrl+c to stop)")
    seq = 0
    try:
        while True:
            seq += 1
            key = str(uuid.uuid4())
            now = datetime.now(timezone.utc).isoformat()
            value = f"seq={seq} ts={now} host={os.environ.get('HOSTNAME', 'unknown')}"

            print(f"[producer] sending seq={seq} key={key}")
            producer.produce(topic, key=key.encode(), value=value.encode(), callback=delivery_report)
            producer.flush()
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\n[producer] stopping")


def run_consumer(topic: str) -> None:
    group = os.environ["CONSUMER_GROUP"]
    sleep_s = float(os.environ.get("CONSUME_SLEEP_MS", "0")) / 1000
    config = {**BASE_CONFIG, "group.id": group, "auto.offset.reset": "earliest"}
    consumer = Consumer(config)
    consumer.subscribe([topic])

    print(f"[consumer] group='{group}' subscribed to '{topic}', processing delay={sleep_s * 1000:.0f}ms (ctrl+c to stop)")
    try:
        while True:
            msg = consumer.poll(timeout=5.0)
            if msg is None:
                print("[consumer] no messages in last 5s, still waiting...")
                continue
            if msg.error():
                raise KafkaException(msg.error())
            key = msg.key().decode() if msg.key() else "(none)"
            value = msg.value().decode()
            print(f"[consumer] partition={msg.partition()} offset={msg.offset()} key={key} value={value}")
            if sleep_s > 0:
                time.sleep(sleep_s)
    except KeyboardInterrupt:
        print("\n[consumer] stopping")
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser(description="Kafka load testing producer/consumer")
    parser.add_argument("topic", help="Kafka topic name")
    parser.add_argument("mode", choices=["producer", "consumer"], help="Run as producer or consumer")
    args = parser.parse_args()

    if args.mode == "producer":
        run_producer(args.topic)
    else:
        run_consumer(args.topic)


if __name__ == "__main__":
    main()
