"""Независимая сверка каждой строки PostgreSQL с CSV, без Spark и PostgreSQL."""

import csv
import psycopg
from psycopg.rows import dict_row
from collections import defaultdict
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path


PRODUCT = ("product_name", "product_brand", "product_category")
KEYS = {
    "product_sales": ("level", *PRODUCT),
    "customer_sales": ("level", "customer_email", "customer_country"),
    "time_sales": ("level", "period"),
    "store_sales": ("level", "store_name", "store_country", "store_city"),
    "supplier_sales": ("level", "supplier_name", "supplier_country"),
    "product_quality": PRODUCT,
}


def read_csv(directory):
    files = sorted(directory.glob("*.csv"))
    if len(files) != 10:
        raise ValueError(f"Ожидалось 10 CSV, найдено {len(files)}")
    rows = []
    for path in files:
        with path.open(encoding="utf-8", newline="") as stream:
            batch = list(csv.DictReader(stream))
        if len(batch) != 1000 or len({r["id"] for r in batch}) != 1000:
            raise ValueError(f"{path.name} должен содержать 1000 строк с разными id")
        for r in batch:
            date = datetime.strptime(r["sale_date"], "%m/%d/%Y")
            r["month"], r["year"] = date.strftime("%Y-%m"), date.strftime("%Y")
            for field in ("sale_quantity", "product_reviews"):
                r[field] = int(r[field])
            for field in ("sale_total_price", "product_price", "product_rating"):
                r[field] = Decimal(r[field])
        rows.extend(batch)
    return rows


def average(rows, field, scale="0.01"):
    value = sum(r[field] for r in rows) / len(rows)
    return value.quantize(Decimal(scale), rounding=ROUND_HALF_UP)


def aggregate(rows, level, *dimensions):
    groups = defaultdict(list)
    for row in rows:
        groups[tuple(row[d] for d in dimensions)].append(row)

    results = []
    for key, group in groups.items():
        out = dict(zip(dimensions, key))
        out.update(level=level, sales_count=len(group),
                   units=sum(r["sale_quantity"] for r in group),
                   revenue=sum(r["sale_total_price"] for r in group))
        if level == "product":
            out["avg_rating"] = average(group, "product_rating", "0.000001")
            out["reviews"] = sum(r["product_reviews"] for r in group)
        if "customer_country" in dimensions:
            out["customers"] = len({r["customer_email"] for r in group})
        if "supplier_name" in dimensions or "supplier_country" in dimensions:
            out["avg_price"] = average(group, "product_price")
        elif level not in ("product", "category"):
            out["avg_check"] = average(group, "sale_total_price")
        results.append(out)
    return results


def ranked(rows, metric, *keys):
    rows.sort(key=lambda r: (-r[metric], *(r[k] for k in keys)))
    for rank, row in enumerate(rows, 1):
        row[metric + "_rank"] = rank
    return rows


def periods(rows, level):
    previous = None
    for row in sorted(aggregate(rows, level, level), key=lambda r: r[level]):
        row["period"] = row.pop(level)
        row["previous_revenue"] = previous
        row["revenue_delta"] = None if previous is None else row["revenue"] - previous
        previous = row["revenue"]
        yield row


def quality(products):
    # Корреляция по товарным группам, с одинаковым весом каждой группы.
    ratings = [p["avg_rating"] for p in products]
    units = [Decimal(p["units"]) for p in products]
    mean_x, mean_y = sum(ratings) / len(ratings), sum(units) / len(units)
    xx = sum((x - mean_x) ** 2 for x in ratings)
    yy = sum((y - mean_y) ** 2 for y in units)
    xy = sum((x - mean_x) * (y - mean_y) for x, y in zip(ratings, units))
    corr = xy / (xx * yy).sqrt()
    high, low = max(ratings), min(ratings)
    most = max(p["reviews"] for p in products)
    for p in products:
        row = {k: p[k] for k in (*PRODUCT, "units", "avg_rating", "reviews")}
        row.update(highest_rating=int(p["avg_rating"] == high),
                   lowest_rating=int(p["avg_rating"] == low),
                   most_reviews=int(p["reviews"] == most),
                   rating_units_corr=corr)
        yield row


def expected_reports(rows):
    products = ranked(aggregate(rows, "product", *PRODUCT), "units", *PRODUCT)
    yield "product_sales", products + aggregate(rows, "category", "product_category")
    customers = aggregate(rows, "customer", "customer_email", "customer_country")
    yield "customer_sales", (ranked(customers, "revenue", "customer_email")
                             + aggregate(rows, "country", "customer_country"))
    yield "time_sales", [*periods(rows, "month"), *periods(rows, "year")]
    stores = aggregate(rows, "store", "store_name")
    yield "store_sales", (ranked(stores, "revenue", "store_name")
                          + aggregate(rows, "city", "store_country", "store_city")
                          + aggregate(rows, "country", "store_country"))
    suppliers = aggregate(rows, "supplier", "supplier_name")
    yield "supplier_sales", (ranked(suppliers, "revenue", "supplier_name")
                             + aggregate(rows, "country", "supplier_country"))
    yield "product_quality", list(quality(products))


def postgres_rows(table):
    with psycopg.connect("host=postgres dbname=lab user=reporting password=reports-local",
                         row_factory=dict_row) as conn:
        conn.read_only = True
        yield from conn.execute(f"SELECT * FROM analytics.{table}")


def verify(table, expected, actual):
    def key(row):
        return tuple(row.get(field) for field in KEYS[table])

    remaining = {key(r): r for r in expected}
    if len(remaining) != len(expected):
        raise ValueError(f"{table} содержит повтор ключа в расчёте по CSV")
    fields = set().union(*(r.keys() for r in expected))
    for row in actual:
        if row.keys() != fields:
            raise ValueError(f"{table}, расхождение в столбцах {fields ^ row.keys()}")
        ident = key(row)
        if ident not in remaining:
            raise ValueError(f"{table}, лишняя строка или повтор ключа {ident}")
        reference = remaining.pop(ident)
        for field in fields:
            want, got = reference.get(field), row[field]
            if isinstance(want, (int, Decimal)) and got is not None:
                got = Decimal(got)
            if field == "rating_units_corr" and got is not None:
                if abs(want - got) <= Decimal("1e-12"):
                    continue
            if want != got:
                raise ValueError(f"{table} {ident} {field}, CSV={want}, PostgreSQL={got}")
    if remaining:
        raise ValueError(f"{table}, нет {len(remaining)} строк, например {next(iter(remaining))}")
    print(f"OK {table} — {len(expected)} строк, {len(fields)} столбцов")


if __name__ == "__main__":
    for name, reference_rows in expected_reports(read_csv(Path("/data"))):
        verify(name, reference_rows, postgres_rows(name))
