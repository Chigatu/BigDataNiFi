"""Локальная настройка Metabase и проверка карточек через API версии 0.52."""
import json
from pathlib import Path
from decimal import Decimal
from time import sleep, monotonic
import psycopg
from http_api import call

BASE = "http://metabase:3000/api"
EMAIL = "lab05@example.org"
PASSWORD = "Mai05.Dashboard!2026"
DB_NAME = "Продажи · PostgreSQL"
TITLE = "Продажи зоотоваров · 2021"
HEADERS = {}


def api(path, method="GET", body=None):
    return call(BASE + path, method, body, HEADERS)


def login(setup=False):
    if setup:
        properties = api("/session/properties")
        token = properties.get("setup-token")
        if token and not properties.get("has-user-setup"):
            api("/setup", "POST", {
                "token": token,
                "user": {"email": EMAIL, "password": PASSWORD,
                         "first_name": "Лабораторная", "last_name": "МАИ"},
                "prefs": {"site_name": "Зоотовары", "site_locale": "ru", "allow_tracking": False},
                "database": None,
            })
    session = api("/session", "POST", {"username": EMAIL, "password": PASSWORD})
    HEADERS["X-Metabase-Session"] = session["id"]


def database():
    for db in api("/database")["data"]:
        if db["name"] == DB_NAME:
            return db["id"]
    db = api("/database", "POST", {
        "engine": "postgres", "name": DB_NAME,
        "details": {"host": "postgres", "port": 5432, "dbname": "lab",
                    "user": "reporting", "password": "reports-local", "ssl": False,
                    "schema-filters-type": "inclusion", "schema-filters-patterns": "analytics"},
        "is_full_sync": True,
    })
    return db["id"]


def dashboard():
    dashboards = api("/dashboard")
    return next((d for d in dashboards if d["name"] == TITLE), None)


def install():
    from cards import cards
    login(setup=True)
    db_id = database()
    dash = dashboard() or api("/dashboard", "POST", {
        "name": TITLE,
        "description": "10 000 продаж. Средний чек оценён по сумме строки. Валюта в источнике не указана."})
    existing = api(f"/dashboard/{dash['id']}")["dashcards"]
    positions = {x["card_id"]: x for x in existing}
    saved = {c["name"]: c for c in api("/card") if c["database_id"] == db_id}
    layout = []
    for i, (name, display, (x, y, w, h), sql, settings) in enumerate(cards(), 1):
        spec = {"name": name, "display": display, "visualization_settings": settings,
                "dataset_query": {"database": db_id, "type": "native", "native": {"query": sql}}}
        card = saved.get(name)
        if not card:
            card = api("/card", "POST", spec)
        elif (card["dataset_query"]["native"]["query"] != sql or card["display"] != display
              or card["visualization_settings"] != settings):
            card = api(f"/card/{card['id']}", "PUT", spec)
        slot = positions.get(card["id"], {})
        layout.append({"id": slot.get("id", -i), "card_id": card["id"], "row": y, "col": x,
                       "size_x": w, "size_y": h, "parameter_mappings": [],
                       "visualization_settings": {}})
    # Сохраняем существующие карточки, добавленные пользователем.
    layout += [item for item in existing if item["card_id"] not in {x["card_id"] for x in layout}]
    api(f"/dashboard/{dash['id']}", "PUT", {"dashcards": layout})
    print(f"Metabase: /dashboard/{dash['id']}, карточек {len(layout)}")


if __name__ == "__main__":
    install()
