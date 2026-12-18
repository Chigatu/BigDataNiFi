"""Независимая сверка исходных CSV, журнала Kafka и исходных записей PostgreSQL."""

import csv
import json
from decimal import Decimal
from pathlib import Path
from time import monotonic

import psycopg
from confluent_kafka import Consumer, TopicPartition
from psycopg.rows import dict_row


TOPIC = "sales"
TOTALS = (10_000, 10_000, 54_623, Decimal("2529852.12"))

def check_totals(stage, totals):
    if totals != TOTALS:
        raise ValueError(f"{stage}, получено {totals}, ожидалось {TOTALS}")
    n, keys, units, revenue = totals
    print(f"OK {stage} — строк {n}, ключей {keys}, единиц {units}, сумма {revenue}")


def load_csv(directory):
    source = {}
    files = sorted(directory.glob("*.csv"))
    if len(files) != 10:
        raise ValueError(f"Ожидалось 10 файлов CSV, найдено {len(files)}")
    for path in files:
        with path.open(encoding="utf-8", newline="") as stream:
            batch = list(csv.DictReader(stream))
        if len(batch) != 1000 or len({int(r["id"]) for r in batch}) != 1000:
            raise ValueError(f"{path.name} должен содержать 1000 строк с уникальными id")
        for row in batch:
            if len(row) != 50 or None in row or None in row.values():
                raise ValueError(f"Неверное число полей в {path.name}, id={row['id']}")
            row["source_file"] = path.name
            source[f"{path.name}:{row['id']}"] = row
    check_totals("CSV", (len(source), len(source),
                         sum(int(r["sale_quantity"]) for r in source.values()),
                         sum(Decimal(r["sale_total_price"]) for r in source.values())))
    return source


def check_kafka(consumer, source):
    # Явное назначение раздела с нулевой позиции не меняет смещения группы NiFi.
    partition = TopicPartition(TOPIC, 0, 0)
    if set(consumer.list_topics(TOPIC, timeout=15).topics[TOPIC].partitions) != {0}:
        raise ValueError(f"Ожидался один раздел {TOPIC}-0")
    low, high = consumer.get_watermark_offsets(partition, timeout=15)
    if low != 0 or high == 0 or high % len(source):
        raise ValueError(f"Неполная история Kafka, диапазон [{low}, {high})")
    consumer.assign([partition])
    latest = {}
    seen = set()
    units, revenue = 0, Decimal(0)
    for offset in range(high):
        deadline = monotonic() + 30
        message = consumer.poll(1)
        while message is None and monotonic() < deadline:
            message = consumer.poll(1)
        if message is None:
            raise TimeoutError(f"Нет сообщения Kafka со смещением {offset}")
        if message.error():
            raise RuntimeError(message.error())
        position = (message.topic(), message.partition(), message.offset())
        if position != (TOPIC, 0, offset):
            raise ValueError(f"Нарушена последовательность Kafka, {position} вместо {offset}")
        key = (message.key() or b"").decode("utf-8")
        if key in seen or key not in source:
            raise ValueError(f"Повторный или неизвестный ключ Kafka {key} на позиции {position}")
        event = json.loads(message.value())
        if event != source[key]:
            raise ValueError(f"Сообщение {key} на позиции {position} отличается от CSV")
        latest[key] = position
        seen.add(key)
        units += int(event["sale_quantity"])
        revenue += Decimal(event["sale_total_price"])
        if (offset + 1) % len(source) == 0:
            start = offset + 1 - len(source)
            check_totals(f"Kafka {TOPIC}-0 [{start}, {offset}]",
                         (offset + 1 - start, len(seen), units, revenue))
            seen.clear()
            units, revenue = 0, Decimal(0)
    return latest


def check_postgres(conn, source, latest):
    conn.read_only = True
    seen = set()
    revenue = Decimal(0)
    units = 0
    with conn.cursor(name="raw_check", row_factory=dict_row) as cursor:
        cursor.execute("SELECT * FROM public.mock_data")
        for row in cursor:
            key = f"{row['source_file']}:{row['id']}"
            if key in seen or key not in source:
                raise ValueError(f"Повторный или неизвестный ключ {key}")
            seen.add(key)
            position = (row["kafka_topic"], row["kafka_partition"], row["kafka_offset"])
            if position != latest[key]:
                raise ValueError(f"{key} в PostgreSQL ссылается на {position} вместо {latest[key]}")
            for name, value in source[key].items():
                if row[name] != value:
                    raise ValueError(f"{key} {name}, CSV={value!r}, PostgreSQL={row[name]!r}")
            units += int(row["sale_quantity"])
            revenue += Decimal(row["sale_total_price"])
    check_totals("PostgreSQL public.mock_data", (len(seen), len(seen), units, revenue))
    print("OK Совпали все 50 исходных полей, имена файлов и координаты сообщений Kafka")


def main():
    source = load_csv(Path("/data"))
    consumer = Consumer({
        "bootstrap.servers": "kafka:9092",
        "group.id": "csv-verifier",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "allow.auto.create.topics": False,
    })
    try:
        latest = check_kafka(consumer, source)
    finally:
        consumer.close()
    with psycopg.connect("host=postgres dbname=lab user=lab password=lab") as conn:
        check_postgres(conn, source, latest)


if __name__ == "__main__":
    main()
