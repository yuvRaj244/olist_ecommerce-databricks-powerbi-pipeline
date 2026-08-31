# Databricks notebook source
# MAGIC %md
# MAGIC ## Dim Date

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 13_gold_dim_date.sql
# MAGIC --
# MAGIC -- Full calendar dimension for time-intelligence DAX later (YoY growth,
# MAGIC -- rolling revenue, etc). One row per day, spanning the actual range of
# MAGIC -- dates that show up in the orders data.
# MAGIC --
# MAGIC -- Surrogate key here is YYYYMMDD as an integer (e.g. 20180615), not an
# MAGIC -- auto-increment IDENTITY column like the other dimensions will use.
# MAGIC -- This is standard practice specifically for date dimensions -- the
# MAGIC -- integer is still a surrogate (not the raw DATE type), but unlike an
# MAGIC -- arbitrary IDENTITY number, it's naturally unique, sorts correctly, and
# MAGIC -- is human-readable on sight. Power BI relationships and DAX both work
# MAGIC -- cleanly with this pattern.
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ecommerce_project.gold.dim_date
# MAGIC USING DELTA AS
# MAGIC
# MAGIC WITH date_range AS (
# MAGIC     -- pulling the actual min/max dates seen across the order lifecycle
# MAGIC     -- instead of hardcoding a range, so this stays correct if the
# MAGIC     -- dataset ever changes
# MAGIC     SELECT
# MAGIC         MIN(order_purchase_timestamp) AS min_date,
# MAGIC         MAX(order_estimated_delivery_date) AS max_date
# MAGIC     FROM ecommerce_project.silver.orders_silver
# MAGIC ),
# MAGIC
# MAGIC all_dates AS (
# MAGIC     -- SEQUENCE + EXPLODE generates one row per calendar day between the
# MAGIC     -- min and max date found above
# MAGIC     SELECT
# MAGIC         explode(
# MAGIC             sequence(
# MAGIC                 date(min_date),
# MAGIC                 date(max_date),
# MAGIC                 interval 1 day
# MAGIC             )
# MAGIC         ) AS full_date
# MAGIC     FROM date_range
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     CAST(date_format(full_date, 'yyyyMMdd') AS INT) AS date_key,
# MAGIC     full_date,
# MAGIC     year(full_date)                    AS year,
# MAGIC     quarter(full_date)                 AS quarter,
# MAGIC     month(full_date)                   AS month,
# MAGIC     date_format(full_date, 'MMMM')     AS month_name,
# MAGIC     day(full_date)                     AS day_of_month,
# MAGIC     dayofweek(full_date)               AS day_of_week,      -- 1 = Sunday ... 7 = Saturday
# MAGIC     date_format(full_date, 'EEEE')     AS day_name,
# MAGIC     weekofyear(full_date)              AS week_of_year,
# MAGIC     CASE WHEN dayofweek(full_date) IN (1, 7) THEN true ELSE false END AS is_weekend
# MAGIC FROM all_dates
# MAGIC ORDER BY full_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- sanity check: row count should roughly equal the number of days
# MAGIC -- between min and max date, and date_key should have no duplicates
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_days,
# MAGIC     COUNT(DISTINCT date_key) AS distinct_date_keys,
# MAGIC     MIN(full_date) AS earliest_date,
# MAGIC     MAX(full_date) AS latest_date
# MAGIC FROM ecommerce_project.gold.dim_date;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dim Customer

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 14_gold_dim_customer.sql
# MAGIC --
# MAGIC -- One row per real person (customer_unique_id), not per order. This is
# MAGIC -- where the customer_id vs customer_unique_id decision from the silver
# MAGIC -- investigation actually gets implemented: customer_id is collapsed down
# MAGIC -- to a list per person instead of being the grain of this table.
# MAGIC --
# MAGIC -- city/state were already confirmed consistent per customer_unique_id
# MAGIC -- during the silver-layer investigation, so MIN() here is just picking
# MAGIC -- the (identical) value, not resolving a real conflict. zip_code_prefix
# MAGIC -- wasn't explicitly checked the same way, so MIN() there is a reasonable
# MAGIC -- representative value, not a guaranteed single truth.
# MAGIC
# MAGIC -- step 1: define the table schema with a real IDENTITY surrogate key.
# MAGIC -- IDENTITY columns can't be created inside a CTAS, so schema and data
# MAGIC -- load have to be two separate steps
# MAGIC CREATE OR REPLACE TABLE ecommerce_project.gold.dim_customer (
# MAGIC     customer_key              BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     customer_unique_id        STRING,
# MAGIC     customer_zip_code_prefix  INT,
# MAGIC     customer_city             STRING,
# MAGIC     customer_state            STRING,
# MAGIC     customer_id_list          ARRAY<STRING>,
# MAGIC     num_orders_placed         INT,
# MAGIC     is_repeat_customer        BOOLEAN
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC -- step 2: populate it. customer_key is deliberately left out of the
# MAGIC -- column list below -- Delta generates it automatically on insert
# MAGIC INSERT INTO ecommerce_project.gold.dim_customer
# MAGIC (
# MAGIC     customer_unique_id,
# MAGIC     customer_zip_code_prefix,
# MAGIC     customer_city,
# MAGIC     customer_state,
# MAGIC     customer_id_list,
# MAGIC     num_orders_placed,
# MAGIC     is_repeat_customer
# MAGIC )
# MAGIC SELECT
# MAGIC     customer_unique_id,
# MAGIC     MIN(customer_zip_code_prefix)              AS customer_zip_code_prefix,
# MAGIC     MIN(customer_city)                         AS customer_city,
# MAGIC     MIN(customer_state)                        AS customer_state,
# MAGIC     collect_set(customer_id)                   AS customer_id_list,
# MAGIC     size(collect_set(customer_id))             AS num_orders_placed,
# MAGIC     size(collect_set(customer_id)) > 1         AS is_repeat_customer
# MAGIC FROM ecommerce_project.bronze.customers_raw
# MAGIC GROUP BY customer_unique_id;
# MAGIC
# MAGIC -- sanity check: row count should match the 96,096 distinct
# MAGIC -- customer_unique_ids found back in the silver investigation, and
# MAGIC -- customer_key should have exactly that many distinct values too
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT customer_key) AS distinct_surrogate_keys,
# MAGIC     SUM(CASE WHEN is_repeat_customer THEN 1 ELSE 0 END) AS repeat_customers
# MAGIC FROM ecommerce_project.gold.dim_customer;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- adds latitude/longitude to dim_customer, sourced from geolocation_silver
# MAGIC -- (this file above) via the customer's zip code prefix
# MAGIC
# MAGIC ALTER TABLE ecommerce_project.gold.dim_customer
# MAGIC ADD COLUMNS (latitude DOUBLE, longitude DOUBLE);
# MAGIC
# MAGIC MERGE INTO ecommerce_project.gold.dim_customer AS c
# MAGIC USING ecommerce_project.silver.geolocation_silver AS g
# MAGIC ON c.customer_zip_code_prefix = g.geolocation_zip_code_prefix
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET c.latitude = g.geolocation_lat, c.longitude = g.geolocation_lng;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT customer_key, latitude, longitude, customer_unique_id, customer_id_list, num_orders_placed
# MAGIC FROM ecommerce_project.gold.dim_customer
# MAGIC ORDER BY num_orders_placed DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_customers,
# MAGIC     SUM(CASE WHEN latitude IS NULL THEN 1 ELSE 0 END) AS missing_coordinates
# MAGIC FROM ecommerce_project.gold.dim_customer;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dim Product

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 15_gold_dim_product.sql
# MAGIC --
# MAGIC -- One row per product. Unlike Dim_Customer, no collapsing/deduping is
# MAGIC -- needed here -- products_silver already has exactly one row per
# MAGIC -- product_id. This is mostly a straight select, pulling in the cleaned
# MAGIC -- English category names (including the 2 manual translation overrides)
# MAGIC -- plus the physical dimension columns for potential shipping/logistics
# MAGIC -- analysis later.
# MAGIC
# MAGIC -- step 1: schema with IDENTITY surrogate key
# MAGIC CREATE OR REPLACE TABLE ecommerce_project.gold.dim_product (
# MAGIC     product_key                     BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     product_id                      STRING,
# MAGIC     product_category_name           STRING,
# MAGIC     product_category_name_english   STRING,
# MAGIC     product_weight_g                INT,
# MAGIC     product_length_cm               INT,
# MAGIC     product_height_cm               INT,
# MAGIC     product_width_cm                INT
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC -- step 2: populate it
# MAGIC INSERT INTO ecommerce_project.gold.dim_product
# MAGIC (
# MAGIC     product_id,
# MAGIC     product_category_name,
# MAGIC     product_category_name_english,
# MAGIC     product_weight_g,
# MAGIC     product_length_cm,
# MAGIC     product_height_cm,
# MAGIC     product_width_cm
# MAGIC )
# MAGIC SELECT
# MAGIC     product_id,
# MAGIC     product_category_name,
# MAGIC     product_category_name_english,
# MAGIC     product_weight_g,
# MAGIC     product_length_cm,
# MAGIC     product_height_cm,
# MAGIC     product_width_cm
# MAGIC FROM ecommerce_project.silver.products_silver;
# MAGIC
# MAGIC -- sanity check: row count should match the 32,951 products from bronze/
# MAGIC -- silver, product_key should be just as unique, and category_english
# MAGIC -- should never be null (it's either a real category or "unknown")
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT product_key) AS distinct_surrogate_keys,
# MAGIC     COUNT(DISTINCT product_id) AS distinct_product_ids,
# MAGIC     SUM(CASE WHEN product_category_name_english IS NULL THEN 1 ELSE 0 END) AS null_english_category
# MAGIC FROM ecommerce_project.gold.dim_product;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dim Seller

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 16_gold_dim_seller.sql
# MAGIC --
# MAGIC -- One row per seller. Building this straight from bronze.sellers_raw
# MAGIC -- rather than a silver table, since the original profiling pass found
# MAGIC -- zero nulls and zero duplicates here -- there was nothing to clean.
# MAGIC --
# MAGIC -- Keeping zip_code_prefix only, not lat/long -- the join to
# MAGIC -- geolocation_silver for actual coordinates happens later, at map-build
# MAGIC -- time in Power BI, rather than being baked into this table.
# MAGIC
# MAGIC -- step 1: schema with IDENTITY surrogate key
# MAGIC CREATE OR REPLACE TABLE ecommerce_project.gold.dim_seller (
# MAGIC     seller_key               BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     seller_id                STRING,
# MAGIC     seller_zip_code_prefix   INT,
# MAGIC     seller_city              STRING,
# MAGIC     seller_state             STRING
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC -- step 2: populate it
# MAGIC INSERT INTO ecommerce_project.gold.dim_seller
# MAGIC (
# MAGIC     seller_id,
# MAGIC     seller_zip_code_prefix,
# MAGIC     seller_city,
# MAGIC     seller_state
# MAGIC )
# MAGIC SELECT
# MAGIC     seller_id,
# MAGIC     seller_zip_code_prefix,
# MAGIC     seller_city,
# MAGIC     seller_state
# MAGIC FROM ecommerce_project.bronze.sellers_raw;
# MAGIC
# MAGIC -- sanity check: row count should match the 3,095 sellers confirmed
# MAGIC -- clean back in the original bronze profiling pass
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT seller_key) AS distinct_surrogate_keys,
# MAGIC     COUNT(DISTINCT seller_id) AS distinct_seller_ids
# MAGIC FROM ecommerce_project.gold.dim_seller;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fact Table: Order Items

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 17_gold_fact_order_items.sql
# MAGIC --
# MAGIC -- One row per order item (matches order_items_raw exactly -- a 3-item
# MAGIC -- order produces 3 rows here). This is the main fact table most of the
# MAGIC -- revenue and SLA KPIs from the blueprint get built on.
# MAGIC --
# MAGIC -- customer_key requires an extra hop: order_items_raw only has order_id,
# MAGIC -- orders_silver has customer_id, and customer_id only maps to
# MAGIC -- customer_unique_id via customers_raw -- that's why there are two joins
# MAGIC -- before reaching dim_customer instead of one.
# MAGIC --
# MAGIC -- order_date_key joins to dim_date on order_purchase_timestamp (cast to
# MAGIC -- a plain date, since dim_date's full_date has no time component).
# MAGIC --
# MAGIC -- order_status, fulfillment_lag_hours, and is_pre_approval_fulfillment
# MAGIC -- come straight from orders_silver -- there's no separate Dim_Order in
# MAGIC -- this model, so these live here as attributes on the fact row itself.
# MAGIC --
# MAGIC -- Using INNER JOINs throughout since every source table involved was
# MAGIC -- already confirmed clean (order_items_raw had zero nulls/duplicates in
# MAGIC -- the original profiling pass) -- the sanity check below confirms no
# MAGIC -- rows silently got dropped by a join that didn't match.
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ecommerce_project.gold.fact_order_items
# MAGIC USING DELTA AS
# MAGIC
# MAGIC SELECT
# MAGIC     oi.order_id,
# MAGIC     oi.order_item_id,
# MAGIC     dc.customer_key,
# MAGIC     dp.product_key,
# MAGIC     ds.seller_key,
# MAGIC     dd.date_key                        AS order_date_key,
# MAGIC     os.order_status,
# MAGIC     os.fulfillment_lag_hours,
# MAGIC     os.is_pre_approval_fulfillment,
# MAGIC     oi.price,
# MAGIC     oi.freight_value
# MAGIC FROM ecommerce_project.bronze.order_items_raw oi
# MAGIC JOIN ecommerce_project.silver.orders_silver os
# MAGIC     ON oi.order_id = os.order_id
# MAGIC JOIN ecommerce_project.bronze.customers_raw c
# MAGIC     ON os.customer_id = c.customer_id
# MAGIC JOIN ecommerce_project.gold.dim_customer dc
# MAGIC     ON c.customer_unique_id = dc.customer_unique_id
# MAGIC JOIN ecommerce_project.gold.dim_product dp
# MAGIC     ON oi.product_id = dp.product_id
# MAGIC JOIN ecommerce_project.gold.dim_seller ds
# MAGIC     ON oi.seller_id = ds.seller_id
# MAGIC JOIN ecommerce_project.gold.dim_date dd
# MAGIC     ON date(os.order_purchase_timestamp) = dd.full_date;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- sanity check: row count should exactly match order_items_raw's
# MAGIC -- 112,650 rows. if it's lower, at least one join dropped rows it
# MAGIC -- shouldn't have. also checking every foreign key actually resolved --
# MAGIC -- any nulls here mean a dimension is missing something it should have
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     SUM(CASE WHEN customer_key IS NULL THEN 1 ELSE 0 END) AS missing_customer_key,
# MAGIC     SUM(CASE WHEN product_key IS NULL THEN 1 ELSE 0 END) AS missing_product_key,
# MAGIC     SUM(CASE WHEN seller_key IS NULL THEN 1 ELSE 0 END) AS missing_seller_key,
# MAGIC     SUM(CASE WHEN order_date_key IS NULL THEN 1 ELSE 0 END) AS missing_date_key
# MAGIC FROM ecommerce_project.gold.fact_order_items;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fact Order Reviews

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 18_gold_fact_order_reviews.sql
# MAGIC --
# MAGIC -- One row per review (matches order_reviews_raw's real row count of
# MAGIC -- 99,224, confirmed back when the multiLine CSV parsing bug was fixed).
# MAGIC --
# MAGIC -- review_date_key is based on review_creation_date, not the order's
# MAGIC -- purchase date -- this table is meant to support "how are reviews
# MAGIC -- trending over time," so the date dimension should reflect when the
# MAGIC -- review happened, not when the order was placed.
# MAGIC --
# MAGIC -- Using a LEFT JOIN to dim_date specifically, not an inner join like the
# MAGIC -- other fact table. Reason: dim_date's calendar only spans
# MAGIC -- order_purchase_timestamp to order_estimated_delivery_date, but reviews
# MAGIC -- get written *after* delivery -- a review_creation_date could easily
# MAGIC -- fall a few days past the end of that calendar range. An inner join
# MAGIC -- here could silently drop real reviews. The sanity check below counts
# MAGIC -- exactly how many rows that affects, if any.
# MAGIC --
# MAGIC -- delivery_delay_days is null whenever order_delivered_customer_date is
# MAGIC -- null (undelivered orders, or one of the 23 quarantined rows from the
# MAGIC -- timestamp sequencing fix) -- not calculated as zero, since that would
# MAGIC -- misleadingly suggest an on-time delivery that didn't actually happen.
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ecommerce_project.gold.fact_order_reviews
# MAGIC USING DELTA AS
# MAGIC
# MAGIC SELECT
# MAGIC     r.review_id,
# MAGIC     r.order_id,
# MAGIC     dc.customer_key,
# MAGIC     dd.date_key                                                      AS review_date_key,
# MAGIC     r.review_score,
# MAGIC     r.review_creation_date,
# MAGIC     r.review_answer_timestamp,
# MAGIC     (unix_timestamp(r.review_answer_timestamp) - unix_timestamp(r.review_creation_date)) / 3600.0
# MAGIC                                                                       AS feedback_latency_hours,
# MAGIC     datediff(os.order_delivered_customer_date, os.order_estimated_delivery_date)
# MAGIC                                                                       AS delivery_delay_days
# MAGIC FROM ecommerce_project.bronze.order_reviews_raw r
# MAGIC JOIN ecommerce_project.silver.orders_silver os
# MAGIC     ON r.order_id = os.order_id
# MAGIC JOIN ecommerce_project.bronze.customers_raw c
# MAGIC     ON os.customer_id = c.customer_id
# MAGIC JOIN ecommerce_project.gold.dim_customer dc
# MAGIC     ON c.customer_unique_id = dc.customer_unique_id
# MAGIC LEFT JOIN ecommerce_project.gold.dim_date dd
# MAGIC     ON date(r.review_creation_date) = dd.full_date;
# MAGIC
# MAGIC -- sanity check: total_rows should be 99224. missing_date_key being
# MAGIC -- greater than 0 would mean some review dates fall outside dim_date's
# MAGIC -- current calendar range and dim_date needs extending
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     SUM(CASE WHEN customer_key IS NULL THEN 1 ELSE 0 END) AS missing_customer_key,
# MAGIC     SUM(CASE WHEN review_date_key IS NULL THEN 1 ELSE 0 END) AS missing_date_key,
# MAGIC     SUM(CASE WHEN delivery_delay_days IS NULL THEN 1 ELSE 0 END) AS reviews_with_no_delivery_date
# MAGIC FROM ecommerce_project.gold.fact_order_reviews;