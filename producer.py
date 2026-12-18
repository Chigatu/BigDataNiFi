"""Каждая логическая CSV-запись становится одним JSON в партиции sales-0."""
import argparse
import csv
import json
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition


def offsets():
    # Только запрос метаданных, без подписки и подтверждения позиции.
    c = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "nifi-sales",
                  "enable.auto.commit": False, "enable.auto.offset.store": False})
    try:
        p = TopicPartition("sales", 0)
        low, high = c.get_watermark_offsets(p, timeout=15)
        return low, high, c.committed([p], timeout=15)[0].offset
    finally:
        c.close()


def messages():
    for i in range(10):
        path = Path("/data") / ("MOCK_DATA.csv" if i == 0 else f"MOCK_DATA ({i}).csv")
        with path.open(encoding="utf-8", newline="") as stream:
            records = list(csv.DictReader(stream))
        if len(records) != 1000 or len({r["id"] for r in records}) != 1000:
            raise ValueError(f"{path.name}: нужны 1000 уникальных id")
        for record in records:
            record["source_file"] = path.name
            key = f"{path.name}:{record['id']}"
            yield key.encode(), json.dumps(record, ensure_ascii=False).encode()


def send(replay):
    low, high, _ = offsets()
    if low != 0:
        raise ValueError(f"Начало топика сместилось на {low}, нужен новый проект")
    if high and high % 10000 == 0 and not replay:
        print(f"Kafka уже содержит {high} сообщений. Для повтора есть флаг --replay.")
        return
    print(f"Начальное смещение sales-0 равно {high}")
    producer = Producer({"bootstrap.servers": "kafka:9092", "enable.idempotence": True,
                         "acks": "all", "linger.ms": 10, "message.timeout.ms": 60000})
    delivered = []
    errors = []

    def ack(error, message):
        if error:
            errors.append(str(error))
        else:
            delivered.append(message.offset())

    # Для прерванной отправки продолжаем партию в том же порядке.
    start = high % 10000
    for i, (key, payload) in enumerate(messages()):
        if i >= start:
            producer.produce("sales", key=key, value=payload, partition=0, on_delivery=ack)
            producer.poll(0)
    remaining = producer.flush(90)
    if remaining or errors or sorted(delivered) != list(range(high, high + 10000 - start)):
        raise RuntimeError(f"Осталось {remaining}, подтверждено {len(delivered)}, ошибки {errors[:3]}")
    print(f"Kafka подтвердила {len(delivered)} сообщений, смещения {min(delivered)}…{max(delivered)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--replay", action="store_true", help="Повторно отправить всю выгрузку")
    send(parser.parse_args().replay)
