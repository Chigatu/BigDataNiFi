"""Запросы к шести витринам и расположение карточек в сетке Metabase."""
import json

BLUE = "#3469B5"
TEAL = "#139985"
AMBER = "#E69B37"


def chart(dim, metric, color=BLUE):
    return {"graph.dimensions": [dim], "graph.metrics": [metric],
            "graph.colors": [color], "graph.x_axis.title_text": "",
            "graph.y_axis.title_text": "", "graph.show_values": True}


def scalar(field, decimals):
    return {"column_settings": {json.dumps(["name", field], separators=(",", ":")):
                                    {"decimals": decimals, "number_style": "decimal"}}}


def cards():
    # Название, вид, положение (столбец, строка, ширина, высота), запрос, настройки.
    for i, (name, field, digits) in enumerate([
            ("Выручка за год", "revenue", 2), ("Строки продаж", "sales_count", 0),
            ("Продано единиц", "units", 0), ("Средний чек по строке", "avg_check", 2)]):
        yield (name, "scalar", (6*i, 0, 6, 3),
               f"SELECT {field} FROM analytics.time_sales WHERE level='year' AND period='2021'",
               scalar(field, digits))
    yield ("Выручка по месяцам", "line", (0, 3, 15, 7),
           """SELECT period AS "Месяц", revenue AS "Выручка" FROM analytics.time_sales
              WHERE level='month' ORDER BY period""",
           {**chart("Месяц", "Выручка"), "graph.show_values": False,
            "graph.y_axis.auto_range": False, "graph.y_axis.min": 180000, "graph.y_axis.max": 240000})
    yield ("Доли категорий в выручке", "pie", (15, 3, 9, 7),
           """SELECT product_category AS "Категория", revenue AS "Выручка"
              FROM analytics.product_sales WHERE level='category' ORDER BY revenue DESC""",
           {"pie.dimension": "Категория", "pie.metric": "Выручка", "pie.show_legend": True,
            "pie.colors": {"Toy": TEAL, "Food": AMBER, "Cage": BLUE}})
    yield ("Изменение выручки к предыдущему месяцу", "bar", (0, 10, 12, 7),
           """SELECT period AS "Месяц", revenue_delta AS "Изменение"
              FROM analytics.time_sales WHERE level='month' AND previous_revenue IS NOT NULL ORDER BY period""",
           {**chart("Месяц", "Изменение", TEAL), "graph.show_values": False})
    yield ("Средний чек по месяцам", "line", (12, 10, 12, 7),
           """SELECT period AS "Месяц", avg_check AS "Чек" FROM analytics.time_sales
              WHERE level='month' ORDER BY period""",
           {**chart("Месяц", "Чек", AMBER), "graph.show_values": False,
            "graph.y_axis.auto_range": False, "graph.y_axis.min": 230, "graph.y_axis.max": 270})
    yield ("Топ-10 товарных групп по количеству", "row", (0, 17, 12, 9),
           """SELECT concat_ws(' / ',product_name,product_brand,product_category) AS "Товар", units AS "Единиц"
              FROM analytics.product_sales WHERE level='product' AND units_rank<=10 ORDER BY units_rank""",
           chart("Товар", "Единиц"))
    yield ("Рейтинги и отзывы по товарным группам", "table", (12, 17, 12, 9),
           """SELECT product_name AS "Товар", product_brand AS "Бренд", product_category AS "Категория",
                     round(avg_rating,2) AS "Рейтинг", reviews AS "Отзывы"
              FROM analytics.product_sales WHERE level='product' AND units_rank<=10 ORDER BY units_rank""", {})
    yield ("Топ-10 покупателей по сумме покупок", "table", (0, 26, 12, 9),
           """SELECT customer_email AS "Покупатель", customer_country AS "Страна",
                     revenue AS "Сумма", avg_check AS "Средний чек"
              FROM analytics.customer_sales WHERE level='customer' AND revenue_rank<=10 ORDER BY revenue_rank""", {})
    yield ("Покупатели по странам · топ-10", "row", (12, 26, 12, 9),
           """SELECT customer_country AS "Страна", customers AS "Клиенты" FROM analytics.customer_sales
              WHERE level='country' ORDER BY customers DESC, customer_country LIMIT 10""",
           chart("Страна", "Клиенты", TEAL))
    yield ("Топ-5 магазинов по выручке", "table", (0, 35, 12, 6),
           """SELECT store_name AS "Магазин", sales_count AS "Продажи", revenue AS "Выручка",
                     avg_check AS "Средний чек" FROM analytics.store_sales
              WHERE level='store' AND revenue_rank<=5 ORDER BY revenue_rank""", {})
    yield ("Топ-5 поставщиков по выручке", "table", (12, 35, 12, 6),
           """SELECT supplier_name AS "Поставщик", sales_count AS "Продажи", revenue AS "Выручка",
                     avg_price AS "Средняя цена" FROM analytics.supplier_sales
              WHERE level='supplier' AND revenue_rank<=5 ORDER BY revenue_rank""", {})
    yield ("Страны магазинов · топ-10 по выручке", "row", (0, 41, 12, 8),
           """SELECT store_country AS "Страна", revenue AS "Выручка" FROM analytics.store_sales
              WHERE level='country' ORDER BY revenue DESC,store_country LIMIT 10""",
           chart("Страна", "Выручка", BLUE))
    yield ("Страны поставщиков · топ-10 по выручке", "row", (12, 41, 12, 8),
           """SELECT supplier_country AS "Страна", revenue AS "Выручка" FROM analytics.supplier_sales
              WHERE level='country' ORDER BY revenue DESC,supplier_country LIMIT 10""",
           chart("Страна", "Выручка", TEAL))
    yield ("Продажи по городам · топ-10 по выручке", "table", (0, 49, 12, 9),
           """SELECT store_country AS "Страна", store_city AS "Город", sales_count AS "Продажи",
                     units AS "Единиц", revenue AS "Выручка" FROM analytics.store_sales
              WHERE level='city' ORDER BY revenue DESC,store_country,store_city LIMIT 10""", {})
    yield ("Самые высокие и низкие рейтинги", "table", (12, 49, 12, 9),
           """SELECT product_name AS "Товар", product_brand AS "Бренд", product_category AS "Категория",
                     avg_rating AS "Рейтинг", units AS "Единиц" FROM analytics.product_quality
              WHERE highest_rating=1 OR lowest_rating=1
              ORDER BY avg_rating DESC,product_name,product_brand,product_category""", {})
    yield ("Лидер по числу отзывов", "table", (0, 58, 15, 4),
           """SELECT product_name AS "Товар", product_brand AS "Бренд", product_category AS "Категория",
                     reviews AS "Отзывы" FROM analytics.product_quality WHERE most_reviews=1""", {})
    yield ("Корреляция рейтинга и объёма продаж", "scalar", (15, 58, 9, 4),
           """SELECT round(max(rating_units_corr)::numeric,6) AS r FROM analytics.product_quality""",
           scalar("r", 6))
