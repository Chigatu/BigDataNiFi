-- Разные роли для служебной БД Metabase, приёмника и чтения витрин.
CREATE ROLE mb LOGIN PASSWORD 'mb-local';
CREATE DATABASE metabase OWNER mb;
CREATE ROLE nifi_writer LOGIN PASSWORD 'nifi-local';
CREATE ROLE reporting LOGIN PASSWORD 'reports-local';
CREATE SCHEMA analytics;
GRANT USAGE ON SCHEMA analytics TO reporting;
ALTER DEFAULT PRIVILEGES IN SCHEMA analytics GRANT SELECT ON TABLES TO reporting;

-- Сохраняем исходные значения JSON до приведения типов. Номер повторяется между CSV.
CREATE TABLE public.mock_data (
    source_file text NOT NULL,
    kafka_topic text NOT NULL,
    kafka_partition integer NOT NULL,
    kafka_offset bigint NOT NULL,
    id text NOT NULL,
    customer_first_name text NOT NULL,
    customer_last_name text NOT NULL,
    customer_age text NOT NULL,
    customer_email text NOT NULL,
    customer_country text NOT NULL,
    customer_postal_code text,
    customer_pet_type text NOT NULL,
    customer_pet_name text NOT NULL,
    customer_pet_breed text NOT NULL,
    seller_first_name text NOT NULL,
    seller_last_name text NOT NULL,
    seller_email text NOT NULL,
    seller_country text NOT NULL,
    seller_postal_code text,
    product_name text NOT NULL,
    product_category text NOT NULL,
    product_price text NOT NULL,
    product_quantity text NOT NULL,
    sale_date text NOT NULL,
    sale_customer_id text NOT NULL,
    sale_seller_id text NOT NULL,
    sale_product_id text NOT NULL,
    sale_quantity text NOT NULL,
    sale_total_price text NOT NULL,
    store_name text NOT NULL,
    store_location text NOT NULL,
    store_city text NOT NULL,
    store_state text,
    store_country text NOT NULL,
    store_phone text NOT NULL,
    store_email text NOT NULL,
    pet_category text NOT NULL,
    product_weight text NOT NULL,
    product_color text NOT NULL,
    product_size text NOT NULL,
    product_brand text NOT NULL,
    product_material text NOT NULL,
    product_description text NOT NULL,
    product_rating text NOT NULL,
    product_reviews text NOT NULL,
    product_release_date text NOT NULL,
    product_expiry_date text NOT NULL,
    supplier_name text NOT NULL,
    supplier_contact text NOT NULL,
    supplier_email text NOT NULL,
    supplier_phone text NOT NULL,
    supplier_address text NOT NULL,
    supplier_city text NOT NULL,
    supplier_country text NOT NULL,
    PRIMARY KEY (source_file, id),
    UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);
GRANT SELECT, INSERT, UPDATE ON public.mock_data TO nifi_writer;
