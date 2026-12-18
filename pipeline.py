"""Оркестрация запуска. Записью строк в public.mock_data занимается только NiFi."""
from pathlib import Path
import psycopg
import metabase
import monitor
import nifi_flow
import producer


def main():
    nifi_flow.configure()
    producer.send(False)
    monitor.wait()
    with psycopg.connect("host=postgres dbname=lab user=lab password=lab") as db:
        db.execute(Path("sql/02_reports.sql").read_text(encoding="utf-8"))
    metabase.install()


if __name__ == "__main__":
    main()
