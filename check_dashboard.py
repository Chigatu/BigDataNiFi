"""Каждую карточку запрашиваем как с дашборда и сравниваем с прямым SQL."""
from decimal import Decimal
import psycopg
from cards import cards
from metabase import api, dashboard, login


def identical(left, right):
    if isinstance(right, (int, float, Decimal)) and left is not None:
        return Decimal(str(left)) == Decimal(str(right))
    return left == right


def check():
    login()
    dash_id = dashboard()["id"]
    slots = api(f"/dashboard/{dash_id}")["dashcards"]
    tested = 0
    with psycopg.connect("host=postgres dbname=lab user=reporting password=reports-local") as conn:
        conn.read_only = True
        for name, display, _, sql, _ in cards():
            matches = [x for x in slots if (x.get("card") or {}).get("name") == name]
            if len(matches) != 1 or matches[0]["card"]["display"] != display:
                raise ValueError(f"{name}: ожидалась одна карточка типа {display}")
            slot = matches[0]
            path = f"/dashboard/{dash_id}/dashcard/{slot['id']}/card/{slot['card_id']}/query"
            actual = api(path, "POST", {"parameters": [], "ignore_cache": True})
            if actual["status"] != "completed":
                raise ValueError(f"{name}: {actual.get('error')}")
            rows = actual["data"]["rows"]
            expected = conn.execute(sql).fetchall()
            if not rows or len(rows) != len(expected) or actual["data"].get("rows_truncated"):
                raise ValueError(f"{name}: Metabase {len(rows)}, PostgreSQL {len(expected)}")
            for idx, (shown, stored) in enumerate(zip(rows, expected)):
                if len(shown) != len(stored) or not all(identical(x,y) for x,y in zip(shown,stored)):
                    raise ValueError(f"{name}, строка {idx+1}: {shown!r} != {stored!r}")
            tested += 1
            print(f"OK {display} — {name}, строк {len(rows)}")
    print(f"OK Metabase /dashboard/{dash_id} — {tested} карточек совпали с PostgreSQL")


if __name__ == "__main__":
    check()
