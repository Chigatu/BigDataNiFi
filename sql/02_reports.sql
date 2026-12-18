-- NiFi записывает по одной строке на продажу. Типы и группировки задаём в PostgreSQL.
CREATE SCHEMA IF NOT EXISTS analytics;

CREATE OR REPLACE VIEW public.typed_sales AS
SELECT source_file, id::integer AS id, kafka_offset,
       to_date(sale_date, 'MM/DD/YYYY') AS sale_date,
       sale_quantity::integer AS sale_quantity,
       sale_total_price::numeric(14,2) AS sale_total_price,
       product_name, product_brand, product_category,
       product_price::numeric(12,2) AS product_price,
       product_rating::numeric(3,1) AS product_rating,
       product_reviews::integer AS product_reviews,
       customer_email, customer_country, store_name, store_country, store_city,
       supplier_name, supplier_country
FROM public.mock_data;

-- 1. Для топ-10 выбираем level='product' AND units_rank <= 10.
-- Равные объёмы упорядочиваем по полному ключу товарной группы.
CREATE OR REPLACE VIEW analytics.product_sales AS
WITH totals AS (
    SELECT CASE WHEN grouping(product_name)=0 THEN 'product' ELSE 'category' END AS level,
           product_name, product_brand, product_category,
           count(*) AS sales_count, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue,
           round(avg(product_rating), 6) AS avg_rating, sum(product_reviews) AS reviews
    FROM public.typed_sales
    GROUP BY GROUPING SETS ((product_name, product_brand, product_category), (product_category))
)
SELECT level, product_name, product_brand, product_category, sales_count, units, revenue,
       CASE WHEN level='product' THEN avg_rating END AS avg_rating,
       CASE WHEN level='product' THEN reviews END AS reviews,
       CASE WHEN level='product' THEN row_number() OVER (
           PARTITION BY level ORDER BY units DESC, product_name COLLATE "C",
                                       product_brand COLLATE "C", product_category COLLATE "C"
       ) END AS units_rank
FROM totals;

-- 2. В источнике нет номера заказа. Средний чек оцениваем по сумме одной строки.
CREATE OR REPLACE VIEW analytics.customer_sales AS
WITH totals AS (
    SELECT CASE WHEN grouping(customer_email)=0 THEN 'customer' ELSE 'country' END AS level,
           customer_email, customer_country, count(DISTINCT customer_email) AS customers,
           count(*) AS sales_count, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue,
           round(avg(sale_total_price), 2) AS avg_check
    FROM public.typed_sales
    GROUP BY GROUPING SETS ((customer_email, customer_country), (customer_country))
)
SELECT level, customer_email, customer_country, customers, sales_count, units, revenue, avg_check,
       CASE WHEN level='customer' THEN row_number() OVER (
           PARTITION BY level ORDER BY revenue DESC, customer_email COLLATE "C"
       ) END AS revenue_rank
FROM totals;

-- 3. Сравниваем выручку с предыдущим периодом того же уровня.
CREATE OR REPLACE VIEW analytics.time_sales AS
WITH dated AS (
    SELECT to_char(sale_date, 'YYYY-MM') AS sale_ym, to_char(sale_date, 'YYYY') AS sale_y,
           sale_quantity, sale_total_price
    FROM public.typed_sales
), totals AS (
    SELECT CASE WHEN grouping(sale_ym)=0 THEN 'month' ELSE 'year' END AS level,
           coalesce(sale_ym, sale_y) AS period,
           count(*) AS sales_count, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue,
           round(avg(sale_total_price), 2) AS avg_check
    FROM dated
    GROUP BY GROUPING SETS ((sale_ym), (sale_y))
), compared AS (
    SELECT totals.*, lag(revenue) OVER (PARTITION BY level ORDER BY period) AS previous_revenue
    FROM totals
)
SELECT level, period, sales_count, units, revenue, avg_check, previous_revenue,
       revenue - previous_revenue AS revenue_delta
FROM compared;

-- 4. Названия магазинов объединяем для топ-5. Города различаем по стране.
CREATE OR REPLACE VIEW analytics.store_sales AS
WITH totals AS (
    SELECT CASE WHEN grouping(store_name)=0 THEN 'store'
                WHEN grouping(store_city)=0 THEN 'city'
                ELSE 'country' END AS level,
           store_name, store_country, store_city,
           count(*) AS sales_count, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue,
           round(avg(sale_total_price), 2) AS avg_check
    FROM public.typed_sales
    GROUP BY GROUPING SETS ((store_name), (store_country, store_city), (store_country))
)
SELECT level, store_name, store_country, store_city, sales_count, units, revenue, avg_check,
       CASE WHEN level='store' THEN row_number() OVER (
           PARTITION BY level ORDER BY revenue DESC, store_name COLLATE "C"
       ) END AS revenue_rank
FROM totals;

-- 5. Каждая строка имеет одинаковый вес в расчёте средней цены поставщика.
CREATE OR REPLACE VIEW analytics.supplier_sales AS
WITH totals AS (
    SELECT CASE WHEN grouping(supplier_name)=0 THEN 'supplier' ELSE 'country' END AS level,
           supplier_name, supplier_country,
           count(*) AS sales_count, sum(sale_quantity) AS units, sum(sale_total_price) AS revenue,
           round(avg(product_price), 2) AS avg_price
    FROM public.typed_sales
    GROUP BY GROUPING SETS ((supplier_name), (supplier_country))
)
SELECT level, supplier_name, supplier_country, sales_count, units, revenue, avg_price,
       CASE WHEN level='supplier' THEN row_number() OVER (
           PARTITION BY level ORDER BY revenue DESC, supplier_name COLLATE "C"
       ) END AS revenue_rank
FROM totals;

-- 6. Одна точка на товарную группу. Сохраняем всех лидеров при равенстве показателей.
CREATE OR REPLACE VIEW analytics.product_quality AS
SELECT product_name, product_brand, product_category, units, avg_rating, reviews,
       (avg_rating = max(avg_rating) OVER ())::integer AS highest_rating,
       (avg_rating = min(avg_rating) OVER ())::integer AS lowest_rating,
       (reviews = max(reviews) OVER ())::integer AS most_reviews,
       corr(avg_rating::double precision, units::double precision) OVER () AS rating_units_corr
FROM analytics.product_sales
WHERE level='product';
