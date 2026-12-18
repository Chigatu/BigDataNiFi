"""Проверка одновременно учитывает позицию Kafka, очереди NiFi и запись в PostgreSQL."""
from time import sleep, monotonic
import psycopg
from producer import offsets
from nifi_flow import api, resources, by_name


def wait():
    root = api("/flow/process-groups/root")["processGroupFlow"]["id"]
    group = by_name(resources(root, "process-groups"), "MAI 05 • Продажи")["id"]
    deadline = monotonic() + 220
    with psycopg.connect("host=postgres dbname=lab user=lab password=lab", autocommit=True) as db:
        db.read_only = True
        while monotonic() < deadline:
            low, high, pos = offsets()
            if low or not high or high % 10000:
                raise ValueError(f"Неполная партия Kafka [{low}, {high})")
            edges = resources(group, "connections")
            blocks = resources(group, "processors")
            running = [p for p in blocks if p["component"]["state"] == "RUNNING"]
            queued = errors = 0
            for edge in edges:
                count = edge["status"]["aggregateSnapshot"]["flowFilesQueued"]
                queued += count
                if set(edge["component"]["selectedRelationships"]) & {"failure", "retry"}:
                    errors += count
            if errors:
                raise RuntimeError(f"В очереди NiFi «Ошибки» {errors} пакетов. Проверьте бюллетени NiFi.")
            rows, first, last = db.execute(
                "SELECT count(*),min(kafka_offset),max(kafka_offset) FROM mock_data").fetchone()
            status = f"nifi-sales={pos}, end={high}, lag={high - pos}, queued={queued}, PG={rows}"
            if (len(running) == 4 and len(edges) == 6 and queued == 0 and high == pos
                    and (rows, first, last) == (10000, high-10000, high-1)):
                print(f"OK {status}, offsets={first}…{last}")
                print(f"NiFi: {group}, счётчики за последние 5 минут")
                for proc in sorted(running, key=lambda x: x["component"]["name"]):
                    metrics = proc["status"]["aggregateSnapshot"]
                    print(f"{proc['component']['name']}: in={metrics['flowFilesIn']}, out={metrics['flowFilesOut']}")
                return
            sleep(2)
    raise TimeoutError(status)


if __name__ == "__main__":
    wait()
