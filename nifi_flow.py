"""Сборка потока из стандартных процессоров NiFi через его REST API."""
import json
from pathlib import Path
from time import sleep, monotonic
from http_api import call

ROOT = "http://nifi:8080/nifi-api"


def api(path, method="GET", body=None):
    return call(ROOT + path, method, body)


def create(group, resource, component):
    return api(f"/process-groups/{group}/{resource}", "POST",
               {"revision": {"version": 0}, "component": component})


def by_name(items, name):
    return next((e for e in items if e["component"].get("name") == name), None)


def resources(group, resource):
    if resource == "controller-services":
        return api(f"/flow/process-groups/{group}/controller-services").get("controllerServices", [])
    return api(f"/flow/process-groups/{group}")["processGroupFlow"]["flow"].get("processGroups" if resource == "process-groups" else resource, [])


def ensure(group, resource, name, **options):
    existing = by_name(resources(group, resource), name)
    if existing is not None:
        return existing
    return create(group, resource, {"name": name, **options})


def install_components():
    root = api("/flow/process-groups/root")["processGroupFlow"]["id"]
    group = ensure(root, "process-groups", "MAI 05 • Продажи", position={"x": 435, "y": 160})["id"]
    for name, kind in [
            ("PostgreSQL", "org.apache.nifi.dbcp.DBCPConnectionPool"),
            ("JSON", "org.apache.nifi.json.JsonTreeReader")]:
        ensure(group, "controller-services", name, type=kind)
    for name, kind, x, y in [
            ("01 · Kafka / sales", "kafka.pubsub.ConsumeKafka_2_6", 0, 0),
            ("02 · Смещение Kafka", "standard.ReplaceText", 0, 230),
            ("03 · Пакеты JSON", "standard.MergeContent", 0, 460),
            ("04 · PostgreSQL / mock_data", "standard.PutDatabaseRecord", 0, 690),
            ("Ошибки", "standard.LogAttribute", 650, 460)]:
        ensure(group, "processors", name, type="org.apache.nifi.processors." + kind, position={"x": x + 380, "y": y + 60})
    return group


def set_state(resource, entity, target):
    path = f"/{resource}/{entity['id']}"
    deadline = monotonic() + 60
    while monotonic() < deadline:
        current = api(path)
        component = current["component"]
        if component["state"] == target:
            return
        if component.get("validationStatus") == "INVALID":
            raise ValueError(f"{component['name']}: {component.get('validationErrors')}")
        if component.get("validationStatus") == "VALID" and component["state"] in ("DISABLED", "STOPPED"):
            api(path + "/run-status", "PUT", {"revision": current["revision"], "state": target})
        sleep(0.5)
    raise TimeoutError(f"{path}: не удалось перейти в {target}")


def configure_service(entity, properties):
    current = api("/controller-services/" + entity["id"])
    if current["component"]["state"] == "DISABLED":
        api("/controller-services/" + entity["id"], "PUT", {
            "revision": current["revision"],
            "component": {"id": entity["id"], "properties": properties}})
    set_state("controller-services", entity, "ENABLED")
    return entity["id"]


def configure_processor(entity, properties, terminate):
    current = api("/processors/" + entity["id"])
    if current["component"]["state"] == "RUNNING":
        return
    config = {"properties": properties, "autoTerminatedRelationships": terminate,
              "schedulingPeriod": "0 sec", "concurrentlySchedulableTaskCount": 1}
    api("/processors/" + entity["id"], "PUT", {
        "revision": current["revision"], "component": {"id": entity["id"], "config": config}})


def connect(group, source, dest, rels):
    for c in resources(group, "connections"):
        conn = c["component"]
        if conn["source"]["id"] == source["id"] and conn["destination"]["id"] == dest["id"]:
            return
    def endpoint(p):
        return {"id": p["id"], "groupId": group, "type": "PROCESSOR"}
    create(group, "connections", {
        "source": endpoint(source), "destination": endpoint(dest), "selectedRelationships": rels,
        "backPressureObjectThreshold": 15000, "backPressureDataSizeThreshold": "128 MB"})


def configure():
    group = install_components()
    services = resources(group, "controller-services")
    pool = configure_service(by_name(services, "PostgreSQL"), {
        "Database Connection URL": "jdbc:postgresql://postgres:5432/lab?reWriteBatchedInserts=true",
        "Database Driver Class Name": "org.postgresql.Driver",
        "database-driver-locations": "/opt/nifi/postgresql.jar",
        "Database User": "nifi_writer", "Password": "nifi-local", "Validation-query": "SELECT 1"})
    # Фиксируем строковый тип всех полей источника, чтобы сохранять ведущие нули.
    schema = json.loads(Path("record.json").read_text())
    reader = configure_service(by_name(services, "JSON"), {
        "schema-access-strategy": "schema-text-property", "schema-text": json.dumps(schema)})
    source, add_offset, batch, sink, errors = sorted(
        resources(group, "processors"), key=lambda e: e["component"]["name"])
    configure_processor(source, {
        "bootstrap.servers": "kafka:9092", "topic": "sales", "group.id": "nifi-sales",
        "auto.offset.reset": "earliest", "max.poll.records": "1000", "Commit Offsets": "true"}, [])
    configure_processor(add_offset, {
        "Evaluation Mode": "Entire text", "Regular Expression": r"^\{",
        "Replacement Value": '{"kafka_topic":"${kafka.topic}","kafka_partition":${kafka.partition},"kafka_offset":${kafka.offset},'
    }, [])
    # Группируем только для пакетной отправки в JDBC. Один JSON остаётся одной записью.
    configure_processor(batch, {
        "Minimum Number of Entries": "250", "Maximum Number of Entries": "250", "Max Bin Age": "2 sec",
        "Delimiter Strategy": "Text", "Header File": "[", "Footer File": "]", "Demarcator File": ","
    }, ["original"])
    configure_processor(sink, {
        "put-db-record-record-reader": reader, "db-type": "PostgreSQL",
        "put-db-record-statement-type": "UPSERT", "put-db-record-dcbp-service": pool,
        "put-db-record-schema-name": "public", "put-db-record-table-name": "mock_data",
        "put-db-record-translate-field-names": "false",
        "put-db-record-update-keys": "source_file,id"
    }, ["success"])
    # Остановленный обработчик сохраняет проблемные записи в очередях для разбора.
    configure_processor(errors, {}, ["success"])
    connect(group, source, add_offset, ["success"])
    connect(group, add_offset, batch, ["success"])
    connect(group, batch, sink, ["merged"])
    connect(group, add_offset, errors, ["failure"])
    connect(group, batch, errors, ["failure"])
    connect(group, sink, errors, ["failure", "retry"])
    for proc in (sink, batch, add_offset, source):
        set_state("processors", proc, "RUNNING")
    print(f"NiFi: 4 процессора RUNNING, группа {group}")
    return group


if __name__ == "__main__":
    configure()
