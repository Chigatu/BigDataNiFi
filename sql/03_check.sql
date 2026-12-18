\set ON_ERROR_STOP on
-- Сверка на полных данных в одном снимке PostgreSQL.
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;

SELECT source_file, count(*) AS records, count(DISTINCT id) AS local_ids,
       sum(sale_quantity) AS units, sum(sale_total_price) AS revenue
FROM public.typed_sales GROUP BY source_file ORDER BY source_file;

SELECT count(*) AS records, count(DISTINCT (source_file,id)) AS source_keys,
       count(DISTINCT kafka_offset) AS offsets, min(kafka_offset), max(kafka_offset),
       sum(sale_quantity) AS units, sum(sale_total_price) AS revenue
FROM public.typed_sales;

DO $$
DECLARE
    result record;
BEGIN
    IF NOT (SELECT count(*) = 10000 AND count(DISTINCT (source_file,id)) = 10000
                   AND count(DISTINCT kafka_offset) = 10000 AND min(kafka_offset) >= 0
                   AND sum(sale_quantity) IS NOT DISTINCT FROM 54623
                   AND sum(sale_total_price) IS NOT DISTINCT FROM 2529852.12
            FROM public.typed_sales)
       OR (SELECT count(*) FROM (
               SELECT source_file FROM public.typed_sales WHERE source_file IS NOT NULL
               GROUP BY source_file
               HAVING count(*) = 1000 AND count(DISTINCT id) = 1000 AND min(id) = 1 AND max(id) = 1000
           ) files) <> 10 THEN
        RAISE EXCEPTION 'Не сошлись исходные файлы, ключи, смещения Kafka или суммы';
    END IF;

    -- У каждого уровня свои строки, но он должен охватывать все продажи ровно один раз.
    FOR result IN
        WITH expected(report, level, groups_expected) AS (
            VALUES ('product_sales','product',3233), ('product_sales','category',3),
                   ('customer_sales','customer',10000), ('customer_sales','country',204),
                   ('time_sales','month',12), ('time_sales','year',1),
                   ('store_sales','store',383), ('store_sales','city',9852), ('store_sales','country',200),
                   ('supplier_sales','supplier',383), ('supplier_sales','country',203)
        ), actual AS (
            SELECT 'product_sales' AS report, level, sales_count, units, revenue FROM analytics.product_sales
            UNION ALL SELECT 'customer_sales', level, sales_count, units, revenue FROM analytics.customer_sales
            UNION ALL SELECT 'time_sales', level, sales_count, units, revenue FROM analytics.time_sales
            UNION ALL SELECT 'store_sales', level, sales_count, units, revenue FROM analytics.store_sales
            UNION ALL SELECT 'supplier_sales', level, sales_count, units, revenue FROM analytics.supplier_sales
        ), totals AS (
            SELECT report, level, count(*) AS groups_actual, sum(sales_count) AS sales,
                   sum(units) AS units, sum(revenue) AS revenue
            FROM actual GROUP BY report, level
        )
        SELECT * FROM expected FULL JOIN totals USING (report,level) ORDER BY report,level
    LOOP
        IF result.groups_actual IS DISTINCT FROM result.groups_expected
           OR result.sales IS DISTINCT FROM 10000 OR result.units IS DISTINCT FROM 54623
           OR result.revenue IS DISTINCT FROM 2529852.12 THEN
            RAISE EXCEPTION 'Неверные итоги уровня %', result;
        END IF;
        RAISE NOTICE 'OK %.% — % строк, % продаж, % единиц, сумма %',
                     result.report, result.level, result.groups_actual,
                     result.sales, result.units, result.revenue;
    END LOOP;

    IF NOT (SELECT count(*) FILTER (WHERE units_rank BETWEEN 1 AND 10) = 10
                   AND count(*) FILTER (WHERE units_rank=1 AND product_name='Cat Toy'
                       AND product_brand='Jayo' AND product_category='Food' AND units=70
                       AND avg_rating=2.927273 AND reviews=7133) = 1
                   AND count(*) FILTER (WHERE level='category' AND product_category='Toy'
                       AND revenue=868101.63) = 1 FROM analytics.product_sales) THEN
        RAISE EXCEPTION 'Неверный топ товаров или итог по категории';
    END IF;

    IF NOT (SELECT count(*) FILTER (WHERE revenue_rank BETWEEN 1 AND 10) = 10
                   AND count(*) FILTER (WHERE revenue_rank=1 AND revenue=499.85 AND avg_check=499.85) = 1
                   AND count(*) FILTER (WHERE level='country' AND customer_country='China'
                       AND customers=1738) = 1 FROM analytics.customer_sales) THEN
        RAISE EXCEPTION 'Неверный топ покупателей или распределение по странам';
    END IF;

    IF NOT (SELECT count(*) FILTER (WHERE period='2021' AND previous_revenue IS NULL
                       AND revenue_delta IS NULL AND avg_check=252.99) = 1
                   AND count(*) FILTER (WHERE period='2021-10' AND revenue=228743.32
                       AND previous_revenue=210623.43 AND revenue_delta=18119.89 AND avg_check=256.44) = 1
                   AND count(*) FILTER (WHERE revenue_delta = revenue - previous_revenue) = 11
            FROM analytics.time_sales) THEN
        RAISE EXCEPTION 'Неверные итоги по времени';
    END IF;

    IF NOT (SELECT count(*) FILTER (WHERE revenue_rank BETWEEN 1 AND 5) = 5
                   AND count(*) FILTER (WHERE revenue_rank=1 AND store_name='Mynte'
                       AND revenue=15751.71 AND avg_check=281.28) = 1 FROM analytics.store_sales) THEN
        RAISE EXCEPTION 'Неверный топ магазинов или средний чек';
    END IF;

    IF NOT (SELECT count(*) FILTER (WHERE revenue_rank BETWEEN 1 AND 5) = 5
                   AND count(*) FILTER (WHERE revenue_rank=1 AND supplier_name='Wikizz'
                       AND revenue=17729.73 AND avg_price=48.67) = 1 FROM analytics.supplier_sales) THEN
        RAISE EXCEPTION 'Неверный топ поставщиков или средняя цена';
    END IF;

    IF (SELECT count(*) = 3233 AND sum(units) = 54623 AND sum(reviews) = 5011895
               AND sum(highest_rating) = 11 AND sum(lowest_rating) = 5 AND sum(most_reviews) = 1
               AND count(*) FILTER (WHERE most_reviews=1 AND reviews=7577 AND product_name='Dog Food'
                   AND product_brand='Npath' AND product_category='Toy') = 1
               AND count(*) FILTER (WHERE abs(rating_units_corr + 0.001574121049402344) < 1e-12) = 3233
        FROM analytics.product_quality) IS NOT TRUE THEN
        RAISE EXCEPTION 'Неверные рейтинги, отзывы или корреляция';
    END IF;
    RAISE NOTICE 'OK Проверены шесть отчётов, топы, средние значения, динамика и корреляция';
END $$;
COMMIT;
