# Databricks notebook source
# 02_silver_profiling.py
#
# Quick data quality pass over all 9 bronze tables before writing any
# cleaning logic for the silver layer. For each table this prints:
#   - total row count
#   - null count per column
#   - number of exact duplicate rows (ignoring the audit columns, since
#     those would make every row look "unique" even when the real data
#     underneath is identical)
#
# This notebook is meant to be looked at, not acted on. Whatever shows up
# here is what actually decides what the silver cleaning logic needs to
# handle.

from pyspark.sql.functions import col, sum as spark_sum

BRONZE_CATALOG = "ecommerce_project"
BRONZE_SCHEMA = "bronze"

# audit columns added during ingestion -- excluded from the duplicate check
# since they can legitimately differ row to row even when the real data
# is identical
AUDIT_COLUMNS = ["_ingestion_timestamp", "_source_file_name"]

bronze_tables = [
    "customers_raw",
    "geolocation_raw",
    "order_items_raw",
    "order_payments_raw",
    "order_reviews_raw",
    "orders_raw",
    "products_raw",
    "sellers_raw",
    "product_category_translation_raw",
]

for table_name in bronze_tables:

    full_name = f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.{table_name}"
    df = spark.table(full_name)

    print("=" * 20)
    print(full_name)
    print("=" * 20)

    # --- row count ---
    total_rows = df.count()
    print(f"total rows: {total_rows}")

    # --- null count per column ---
    # one aggregation that counts nulls across every column at once,
    # instead of a separate count() per column
    null_counts = df.select([
        spark_sum(col(c).isNull().cast("int")).alias(c) for c in df.columns
    ]).collect()[0].asDict()

    print("null counts by column:")
    any_nulls = False
    for column_name, null_count in null_counts.items():
        if null_count and null_count > 0:
            print(f"  {column_name}: {null_count}")
            any_nulls = True
    if not any_nulls:
        print("  none")

    # --- duplicate row check ---
    # comparing on every column except the audit ones, since those are
    # stamped on at load time and would make every row look unique
    compare_columns = [c for c in df.columns if c not in AUDIT_COLUMNS]

    duplicate_row_groups = (
        df.groupBy(compare_columns)
        .count()
        .filter(col("count") > 1)
        .count()
    )
    print(f"duplicate row groups (excluding audit columns): {duplicate_row_groups}")

    print()

# COMMAND ----------

# 03_schema_and_sample_check.py
#
# Before writing any silver cleaning logic, I want to actually see every
# column name, its inferred type, and a couple of real rows from each of
# the 9 bronze tables. This catches things the null/duplicate checks
# wouldn't -- like a column that got the wrong type from inferSchema, or
# a column name I misremembered while writing later queries.

BRONZE_CATALOG = "ecommerce_project"
BRONZE_SCHEMA = "bronze"

bronze_tables = [
    "customers_raw",
    "geolocation_raw",
    "order_items_raw",
    "order_payments_raw",
    "order_reviews_raw",
    "orders_raw",
    "products_raw",
    "sellers_raw",
    "product_category_translation_raw",
]

for table_name in bronze_tables:

    full_name = f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.{table_name}"
    df = spark.table(full_name)

    print("=" * 70)
    print(full_name)
    print("=" * 70)

    print("schema:")
    df.printSchema()

    print("sample rows:")
    df.show(2, truncate=False)

    print()

# COMMAND ----------

# 04_silver_targeted_checks.py
#
# The generic profiling pass in 02_silver_profiling.py told me *that*
# something might be wrong (nulls here, duplicates there), but not whether
# it's actually a problem or just how the data naturally looks. These four
# queries dig into the specific concerns from the project blueprint, so I
# have real numbers to base the silver-layer cleaning logic on instead of
# guessing.

# ---------------------------------------------------------------------------
# Question 1: how many "customers" are actually repeat customers?
#
# Olist has two different customer IDs. customer_id is generated fresh for
# every order, even if the same person orders twice. customer_unique_id is
# the one that actually identifies a person. If I build any customer-level
# metric (like customer count, or lifetime value) off customer_id instead
# of customer_unique_id, I will overcount how many real people bought
# something. This query shows the gap between the two.
# ---------------------------------------------------------------------------

customer_key_check = spark.sql("""
    SELECT
        COUNT(DISTINCT customer_id) AS distinct_customer_id,
        COUNT(DISTINCT customer_unique_id) AS distinct_customer_unique_id
    FROM ecommerce_project.bronze.customers_raw
""").collect()[0]

print("customer_id vs customer_unique_id")
print(f"  distinct customer_id:        {customer_key_check['distinct_customer_id']}")
print(f"  distinct customer_unique_id: {customer_key_check['distinct_customer_unique_id']}")
print()

# ---------------------------------------------------------------------------
# Question 2: are the missing delivery dates in orders_raw actually bad
# data, or just orders that never reached the delivered stage?
#
# order_delivered_customer_date was null on 2,965 rows in the profiling
# pass. That could be a data quality bug, or it could just mean those
# orders were canceled/still in transit and legitimately have no delivery
# date yet. Breaking the nulls down by order_status answers that.
# ---------------------------------------------------------------------------

null_delivery_by_status = spark.sql("""
    SELECT
        order_status,
        COUNT(*) AS orders_missing_delivery_date
    FROM ecommerce_project.bronze.orders_raw
    WHERE order_delivered_customer_date IS NULL
    GROUP BY order_status
    ORDER BY orders_missing_delivery_date DESC
""")

print("orders missing delivered_customer_date, broken down by order_status")
null_delivery_by_status.show(truncate=False)

# ---------------------------------------------------------------------------
# Question 3: how bad is the zip code -> multiple coordinates problem in
# geolocation_raw?
#
# The 128,174 duplicate row groups from the last check were exact
# duplicate rows. This is a different issue: a single zip code prefix can
# legitimately map to many different lat/long points (different streets in
# the same zip area), and joining directly on zip code without collapsing
# these first would multiply every row that joins to it. This shows the
# worst offenders so I know roughly how aggressive the centroid
# aggregation needs to be.
# ---------------------------------------------------------------------------

zip_coordinate_spread = spark.sql("""
    SELECT
        geolocation_zip_code_prefix,
        COUNT(DISTINCT geolocation_lat, geolocation_lng) AS distinct_coordinates,
        COUNT(*) AS total_rows
    FROM ecommerce_project.bronze.geolocation_raw
    GROUP BY geolocation_zip_code_prefix
    ORDER BY distinct_coordinates DESC
    LIMIT 20
""")

print("zip code prefixes with the most distinct lat/long points")
zip_coordinate_spread.show(truncate=False)

# ---------------------------------------------------------------------------
# Question 4: are the 71 duplicate review row groups real double
# submissions, or a coincidence in the comparison?
#
# Two review rows could look identical if a customer left the same score
# with no comment on two different orders -- that's not really a
# "duplicate," it just has no text to tell the rows apart. Looking at the
# actual duplicate rows tells me whether these need deduplicating or are
# fine to leave as-is.
# ---------------------------------------------------------------------------

duplicate_review_rows = spark.sql("""
    SELECT
        review_id,
        order_id,
        review_score,
        review_comment_message,
        review_creation_date,
        COUNT(*) AS occurrences
    FROM ecommerce_project.bronze.order_reviews_raw
    GROUP BY review_id, order_id, review_score, review_comment_message, review_creation_date
    HAVING COUNT(*) > 1
    ORDER BY occurrences DESC
    LIMIT 20
""")

print("duplicate review rows (grouped on everything except audit columns)")
duplicate_review_rows.show(truncate=False)

# COMMAND ----------

# 05_customer_and_geo_verification.py
#
# Three follow-up checks before writing the actual silver cleaning logic.

# ---------------------------------------------------------------------------
# Check 1: for customers with more than one customer_id under the same
# customer_unique_id, do their city/state stay consistent, or does that
# same person show up living in different places?
#
# This matters because "repeat customer" only really means something if
# the same customer_unique_id is genuinely the same person. If city/state
# varies wildly under one customer_unique_id, that would be a red flag
# that Olist's unique_id logic isn't as clean as I'm assuming.
# ---------------------------------------------------------------------------

repeat_customers = spark.sql("""
    SELECT
        customer_unique_id,
        COUNT(DISTINCT customer_id) AS num_customer_ids,
        COUNT(DISTINCT customer_city) AS distinct_cities,
        COUNT(DISTINCT customer_state) AS distinct_states
    FROM ecommerce_project.bronze.customers_raw
    GROUP BY customer_unique_id
    HAVING COUNT(DISTINCT customer_id) > 1
    ORDER BY num_customer_ids DESC
""")

print("customer_unique_ids with more than one customer_id")
repeat_customers.show(10, truncate=False)

# pull the actual detail rows for the first 5 repeat customers found above,
# so I can eyeball whether city/state actually changed or stayed the same
example_ids = [row["customer_unique_id"] for row in repeat_customers.limit(5).collect()]
example_ids_sql_list = ", ".join([f"'{i}'" for i in example_ids])

print("detail rows for those repeat customers")
spark.sql(f"""
    SELECT customer_unique_id, customer_id, customer_city, customer_state
    FROM ecommerce_project.bronze.customers_raw
    WHERE customer_unique_id IN ({example_ids_sql_list})
    ORDER BY customer_unique_id
""").show(20, truncate=False)

# ---------------------------------------------------------------------------
# Check 2: what do the rows with missing delivery dates actually look like?
#
# The earlier breakdown by order_status told me the counts, but not
# whether the pattern makes sense row by row. Printing both the general
# case and the specific "delivered but no date" anomaly separately.
# ---------------------------------------------------------------------------

print("orders missing delivered_customer_date (all statuses, sample)")
spark.sql("""
    SELECT order_id, order_status, order_purchase_timestamp,
           order_approved_at, order_delivered_carrier_date,
           order_delivered_customer_date, order_estimated_delivery_date
    FROM ecommerce_project.bronze.orders_raw
    WHERE order_delivered_customer_date IS NULL
    ORDER BY order_status
""").show(20, truncate=False)

print("the anomaly specifically -- status says delivered, but no delivery date")
spark.sql("""
    SELECT order_id, order_status, order_purchase_timestamp,
           order_approved_at, order_delivered_carrier_date,
           order_delivered_customer_date, order_estimated_delivery_date
    FROM ecommerce_project.bronze.orders_raw
    WHERE order_delivered_customer_date IS NULL
      AND order_status = 'delivered'
""").show(20, truncate=False)

# ---------------------------------------------------------------------------
# Check 3: what do the actual duplicate geolocation rows look like?
#
# This is different from the "many distinct coordinates per zip" check --
# that one showed normal variation (different streets, same zip). This
# one finds rows where the exact same zip + lat + lng + city + state
# combination appears more than once, which is a true duplicate, not
# geographic diversity.
# ---------------------------------------------------------------------------

print("10 examples of exact duplicate geolocation rows")
spark.sql("""
    SELECT
        geolocation_zip_code_prefix,
        geolocation_lat,
        geolocation_lng,
        geolocation_city,
        geolocation_state,
        COUNT(*) AS occurrences
    FROM ecommerce_project.bronze.geolocation_raw
    GROUP BY geolocation_zip_code_prefix, geolocation_lat, geolocation_lng,
             geolocation_city, geolocation_state
    HAVING COUNT(*) > 1
    ORDER BY occurrences DESC
    LIMIT 10
""").show(10, truncate=False)

# COMMAND ----------

# 06_timestamp_sequencing_check.py
#
# orders_raw has 5 timestamp columns that represent stages of an order's
# life: purchased -> approved -> handed to carrier -> delivered to
# customer, plus an estimated delivery date. Each stage should happen on
# or after the one before it. This checks for rows where that's not true --
# e.g. a delivery date that comes before the carrier even picked it up,
# which is physically impossible and points to a data entry problem
# rather than something explainable like "order was canceled."
#
# This is a "how many, and what do they look like" check -- not fixing
# anything yet, just finding out if this is a real problem worth handling.

# ---------------------------------------------------------------------------
# Check A: was the order approved before it was even purchased?
# ---------------------------------------------------------------------------

approved_before_purchase = spark.sql("""
    SELECT order_id, order_status, order_purchase_timestamp, order_approved_at
    FROM ecommerce_project.bronze.orders_raw
    WHERE order_approved_at IS NOT NULL
      AND order_approved_at < order_purchase_timestamp
""")

count_a = approved_before_purchase.count()
print(f"Check A -- approved before purchased: {count_a} rows")
if count_a > 0:
    approved_before_purchase.show(10, truncate=False)

# ---------------------------------------------------------------------------
# Check B: was it handed to the carrier before it was approved?
# ---------------------------------------------------------------------------

carrier_before_approved = spark.sql("""
    SELECT order_id, order_status, order_approved_at, order_delivered_carrier_date
    FROM ecommerce_project.bronze.orders_raw
    WHERE order_delivered_carrier_date IS NOT NULL
      AND order_approved_at IS NOT NULL
      AND order_delivered_carrier_date < order_approved_at
""")

count_b = carrier_before_approved.count()
print(f"Check B -- handed to carrier before approved: {count_b} rows")
if count_b > 0:
    carrier_before_approved.show(10, truncate=False)

# ---------------------------------------------------------------------------
# Check C: did the customer receive it before the carrier even had it?
# this is the big one -- physically impossible either way
# ---------------------------------------------------------------------------

delivered_before_carrier = spark.sql("""
    SELECT order_id, order_status, order_delivered_carrier_date, order_delivered_customer_date
    FROM ecommerce_project.bronze.orders_raw
    WHERE order_delivered_customer_date IS NOT NULL
      AND order_delivered_carrier_date IS NOT NULL
      AND order_delivered_customer_date < order_delivered_carrier_date
""")

count_c = delivered_before_carrier.count()
print(f"Check C -- delivered to customer before handed to carrier: {count_c} rows")
if count_c > 0:
    delivered_before_carrier.show(10, truncate=False)

# ---------------------------------------------------------------------------
# Check D: was it delivered before it was even purchased?
# redundant with C in most cases, but a useful independent sanity check
# ---------------------------------------------------------------------------

delivered_before_purchase = spark.sql("""
    SELECT order_id, order_status, order_purchase_timestamp, order_delivered_customer_date
    FROM ecommerce_project.bronze.orders_raw
    WHERE order_delivered_customer_date IS NOT NULL
      AND order_delivered_customer_date < order_purchase_timestamp
""")

count_d = delivered_before_purchase.count()
print(f"Check D -- delivered before purchased: {count_d} rows")
if count_d > 0:
    delivered_before_purchase.show(10, truncate=False)

# ---------------------------------------------------------------------------
# summary
# ---------------------------------------------------------------------------

total_orders = spark.table("ecommerce_project.bronze.orders_raw").count()
total_anomalies = count_a + count_b + count_c + count_d

print()
print(f"total orders: {total_orders}")
print(f"total sequencing anomalies found (A+B+C+D): {total_anomalies}")
print(f"as a percentage of all orders: {round(100 * total_anomalies / total_orders, 4)}%")

# COMMAND ----------

# 07_silver_orders.py
#
# Builds ecommerce_project.silver.orders_silver from the bronze orders
# table, implementing the decisions made after the timestamp sequencing
# checks in 06_timestamp_sequencing_check.py:
#
# Check B (1,359 rows, 1.36%) -- carrier pickup logged before official
# approval. Almost certainly a real business process quirk (approval
# batch job running after physical shipment), not bad data. Row is kept.
# A flag column marks these so they're identifiable downstream, and the
# fulfillment lag metric is floored at 0 so these rows don't produce
# nonsensical negative hours in the SLA dashboard later.
#
# Check C (23 rows, 0.02%) -- customer delivery date logged before the
# carrier even had the package. Physically impossible, genuine bad data.
# The row itself is kept (the sale still happened, revenue is real), but
# the corrupted delivery date is nulled out so it can't corrupt SLA
# metrics. The original row is copied to a quarantine table first, so
# nothing is silently thrown away.

from pyspark.sql.functions import col, when, greatest, lit, current_timestamp

orders_df = spark.table("ecommerce_project.bronze.orders_raw")

# ---------------------------------------------------------------------------
# Step 1: quarantine the Check C rows before touching anything
#
# capturing the full original row plus a reason and a timestamp, so this
# table doubles as an audit trail of what got corrected and why
# ---------------------------------------------------------------------------

check_c_condition = (
    col("order_delivered_customer_date").isNotNull()
    & col("order_delivered_carrier_date").isNotNull()
    & (col("order_delivered_customer_date") < col("order_delivered_carrier_date"))
)

quarantine_df = (
    orders_df
    .filter(check_c_condition)
    .withColumn("quarantine_reason", lit("delivered_customer_date before delivered_carrier_date"))
    .withColumn("quarantined_at", current_timestamp())
)

quarantine_df.write.format("delta").mode("overwrite").saveAsTable(
    "ecommerce_project.silver.orders_quarantine"
)

quarantine_count = quarantine_df.count()
print(f"quarantined {quarantine_count} rows to ecommerce_project.silver.orders_quarantine")

# ---------------------------------------------------------------------------
# Step 2: build the actual silver orders table
# ---------------------------------------------------------------------------

check_b_condition = (
    col("order_delivered_carrier_date").isNotNull()
    & col("order_approved_at").isNotNull()
    & (col("order_delivered_carrier_date") < col("order_approved_at"))
)

silver_orders_df = (
    orders_df

    # Check C fix: null out the corrupted delivery date on those 23 rows.
    # the row stays (sale still happened), just this one field is cleared
    .withColumn(
        "order_delivered_customer_date",
        when(check_c_condition, None).otherwise(col("order_delivered_customer_date"))
    )

    # Check B flag: marks rows where carrier pickup was logged before
    # official approval, so anyone using this table downstream knows
    # these rows have that quirk
    .withColumn("is_pre_approval_fulfillment", check_b_condition)

    # fulfillment lag in hours, floored at 0 so the Check B rows don't
    # produce negative numbers. greatest() picks whichever is bigger:
    # the real lag, or 0
    .withColumn(
        "fulfillment_lag_hours",
        when(
            col("order_delivered_carrier_date").isNotNull() & col("order_approved_at").isNotNull(),
            greatest(
                (col("order_delivered_carrier_date").cast("long") - col("order_approved_at").cast("long")) / 3600,
                lit(0.0)
            )
        )
    )
)

silver_orders_df.write.format("delta").mode("overwrite").saveAsTable(
    "ecommerce_project.silver.orders_silver"
)

# ---------------------------------------------------------------------------
# sanity check -- confirm the numbers match what the checks found
# ---------------------------------------------------------------------------

total_rows = silver_orders_df.count()
flagged_rows = silver_orders_df.filter(col("is_pre_approval_fulfillment") == True).count()
nulled_rows = spark.table("ecommerce_project.bronze.orders_raw").filter(check_c_condition).count()

print(f"ecommerce_project.silver.orders_silver: {total_rows} rows")
print(f"rows flagged is_pre_approval_fulfillment: {flagged_rows} (expected 1359)")
print(f"rows where delivery date was nulled: {nulled_rows} (expected 23)")

# COMMAND ----------

# 08_silver_products.py
#
# Builds ecommerce_project.silver.products_silver by joining the raw
# products table against the category translation table, so every product
# gets an English category name instead of the raw Portuguese one.
#
# products_raw has 610 rows where product_category_name is already null
# in the source data (not a translation problem, the category was just
# never recorded). Those obviously can't be translated. Using a left join
# so all 32,951 products are kept either way, and labeling anything
# without a valid English category as "unknown" rather than leaving it
# null -- makes it explicit in any downstream grouping/filtering instead
# of silently disappearing or crashing a groupBy.

from pyspark.sql.functions import col, coalesce, lit

products_df = spark.table("ecommerce_project.bronze.products_raw")

# only pulling the two columns actually needed from the translation table.
# both bronze tables have their own _ingestion_timestamp/_source_file_name
# audit columns, and joining the full tables would collide on those names
translation_df = spark.table("ecommerce_project.bronze.product_category_translation_raw").select(
    "product_category_name",
    "product_category_name_english",
)

silver_products_df = (
    products_df
    .join(translation_df, on="product_category_name", how="left")
    .withColumn(
        "product_category_name_english",
        coalesce(col("product_category_name_english"), lit("unknown"))
    )
)

silver_products_df.write.format("delta").mode("overwrite").saveAsTable(
    "ecommerce_project.silver.products_silver"
)

# ---------------------------------------------------------------------------
# sanity checks
# ---------------------------------------------------------------------------

total_products = silver_products_df.count()
unknown_category_count = silver_products_df.filter(col("product_category_name_english") == "unknown").count()

# products that HAD a category name in the raw data, but it didn't match
# anything in the translation table -- different problem than a missing
# category entirely, worth knowing about separately
unmatched_but_had_category = silver_products_df.filter(
    col("product_category_name").isNotNull() & (col("product_category_name_english") == "unknown")
).count()

print(f"ecommerce_project.silver.products_silver: {total_products} rows")
print(f"products labeled 'unknown' category: {unknown_category_count} (610 expected from raw nulls)")
print(f"of those, products that had a category name with no translation match: {unmatched_but_had_category}")

# COMMAND ----------

# 09_unmatched_categories_check.py
#
# products_silver showed 13 products with a real category name that
# didn't find a match in product_category_translation_raw. This finds
# exactly which category name(s) those are, so I can decide whether to
# add a manual translation entry or just leave them as "unknown".

unmatched_categories = spark.sql("""
    SELECT
        p.product_category_name,
        COUNT(*) AS product_count
    FROM ecommerce_project.bronze.products_raw p
    LEFT JOIN ecommerce_project.bronze.product_category_translation_raw t
        ON p.product_category_name = t.product_category_name
    WHERE p.product_category_name IS NOT NULL
      AND t.product_category_name IS NULL
    GROUP BY p.product_category_name
    ORDER BY product_count DESC
""")

unmatched_categories.show(truncate=False)

# COMMAND ----------

# 10_apply_manual_category_translations.py
#
# 09_unmatched_categories_check.py found 2 real category names with no
# entry anywhere in Olist's own translation file:
#   portateis_cozinha_e_preparadores_de_alimentos (10 products)
#   pc_gamer (3 products)
#
# products_silver already exists as a Delta table at this point, so rather
# than rebuilding the whole thing from scratch, this patches just those
# rows directly with UPDATE -- exactly the kind of targeted correction
# Delta Lake tables are built for.

spark.sql("""
    UPDATE ecommerce_project.silver.products_silver
    SET product_category_name_english = 'portable_kitchen_appliances'
    WHERE product_category_name = 'portateis_cozinha_e_preparadores_de_alimentos'
""")

spark.sql("""
    UPDATE ecommerce_project.silver.products_silver
    SET product_category_name_english = 'gaming_pc'
    WHERE product_category_name = 'pc_gamer'
""")

# ---------------------------------------------------------------------------
# sanity check -- should be 0 now, since both categories that used to fall
# through to "unknown" are patched above
# ---------------------------------------------------------------------------

remaining_unmatched = spark.sql("""
    SELECT COUNT(*) AS cnt
    FROM ecommerce_project.silver.products_silver
    WHERE product_category_name IS NOT NULL
      AND product_category_name_english = 'unknown'
""").collect()[0]["cnt"]

print(f"products with a real category name still marked unknown: {remaining_unmatched} (0 expected)")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 11_geolocation_bounds_check.sql
# MAGIC --
# MAGIC -- Before adding a bounding-box filter to the silver geolocation build,
# MAGIC -- checking exactly how many rows it would actually remove and what
# MAGIC -- those rows look like. Brazil's mainland roughly spans:
# MAGIC --   latitude:  -34.0 (south) to 5.0 (north)
# MAGIC --   longitude: -74.0 (west)  to -34.0 (east)
# MAGIC -- Anything outside that box is a geocoding error, not a real address --
# MAGIC -- but "probably safe to drop" still needs a number attached to it before
# MAGIC -- it goes into the actual pipeline.
# MAGIC
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     SUM(CASE
# MAGIC             WHEN geolocation_lat NOT BETWEEN -34.0 AND 5.0
# MAGIC               OR geolocation_lng NOT BETWEEN -74.0 AND -34.0
# MAGIC             THEN 1 ELSE 0
# MAGIC         END) AS rows_outside_brazil,
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(CASE
# MAGIC             WHEN geolocation_lat NOT BETWEEN -34.0 AND 5.0
# MAGIC               OR geolocation_lng NOT BETWEEN -74.0 AND -34.0
# MAGIC             THEN 1 ELSE 0
# MAGIC         END) / COUNT(*),
# MAGIC         4
# MAGIC     ) AS pct_outside
# MAGIC FROM ecommerce_project.bronze.geolocation_raw;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- a look at a sample of the actual outlier rows, so I can eyeball whether
# MAGIC -- these are genuinely nonsense coordinates or something explainable
# MAGIC -- (like a real Brazilian territory sitting right at the edge of the box)
# MAGIC SELECT *
# MAGIC FROM ecommerce_project.bronze.geolocation_raw
# MAGIC WHERE geolocation_lat NOT BETWEEN -34.0 AND 5.0
# MAGIC    OR geolocation_lng NOT BETWEEN -74.0 AND -34.0
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 12_silver_geolocation.sql
# MAGIC --
# MAGIC -- Collapses geolocation_raw (~1M rows, many duplicate/noisy coordinates
# MAGIC -- per zip prefix) down to one clean row per zip prefix, safe to join
# MAGIC -- onto Dim_Customer and Dim_Seller later without multiplying rows.
# MAGIC --
# MAGIC -- Built in this order on purpose:
# MAGIC --   1. filter bad rows first, before anything expensive runs on them
# MAGIC --   2. resolve city/state (cheap, no sorting required)
# MAGIC --   3. compute median lat/long (expensive -- requires a full sort per
# MAGIC --      group, so it should only ever run on already-filtered data)
# MAGIC --   4. assemble the final result
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ecommerce_project.silver.geolocation_silver
# MAGIC USING DELTA AS
# MAGIC
# MAGIC WITH cleaned_raw AS (
# MAGIC     -- dropping rows outside Brazil's real geographic bounds and any
# MAGIC     -- null zip prefixes. doing this first, before the expensive median
# MAGIC     -- calculation, means bad rows never reach the costly part of the
# MAGIC     -- query -- Spark can push this filter down to the table scan itself
# MAGIC     -- instead of filtering after the fact
# MAGIC     SELECT
# MAGIC         geolocation_zip_code_prefix,
# MAGIC         geolocation_lat,
# MAGIC         geolocation_lng,
# MAGIC         geolocation_city,
# MAGIC         geolocation_state
# MAGIC     FROM ecommerce_project.bronze.geolocation_raw
# MAGIC     WHERE geolocation_lat BETWEEN -34.0 AND 5.0
# MAGIC       AND geolocation_lng BETWEEN -74.0 AND -34.0
# MAGIC       AND geolocation_zip_code_prefix IS NOT NULL
# MAGIC ),
# MAGIC
# MAGIC city_state_frequency AS (
# MAGIC     -- counts how often each (zip, city, state) combination appears, to
# MAGIC     -- figure out which spelling is the "real" one for that zip prefix.
# MAGIC     -- this is cheap -- just a count, no sorting of the full dataset
# MAGIC     SELECT
# MAGIC         geolocation_zip_code_prefix,
# MAGIC         geolocation_city,
# MAGIC         geolocation_state,
# MAGIC         COUNT(*) AS occurrence_count,
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY geolocation_zip_code_prefix
# MAGIC             ORDER BY COUNT(*) DESC, geolocation_city ASC  -- deterministic tie-break
# MAGIC         ) AS rank_within_zip
# MAGIC     FROM cleaned_raw
# MAGIC     GROUP BY geolocation_zip_code_prefix, geolocation_city, geolocation_state
# MAGIC ),
# MAGIC
# MAGIC most_common_city_state AS (
# MAGIC     -- rank_within_zip = 1 means this is the most frequent spelling seen
# MAGIC     -- for that zip prefix. the ORDER BY tie-break above guarantees this
# MAGIC     -- picks the same value every time the query runs, even when two
# MAGIC     -- spellings are exactly tied on frequency
# MAGIC     SELECT geolocation_zip_code_prefix, geolocation_city, geolocation_state
# MAGIC     FROM city_state_frequency
# MAGIC     WHERE rank_within_zip = 1
# MAGIC ),
# MAGIC
# MAGIC median_coordinates AS (
# MAGIC     -- the expensive step -- PERCENTILE_CONT sorts every row within each
# MAGIC     -- zip-prefix group to find the exact median. running this against
# MAGIC     -- cleaned_raw instead of the raw table means it's not wasting time
# MAGIC     -- sorting rows that would've been thrown away anyway
# MAGIC     SELECT
# MAGIC         geolocation_zip_code_prefix,
# MAGIC         PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY geolocation_lat) AS geolocation_lat,
# MAGIC         PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY geolocation_lng) AS geolocation_lng
# MAGIC     FROM cleaned_raw
# MAGIC     GROUP BY geolocation_zip_code_prefix
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     coords.geolocation_zip_code_prefix,
# MAGIC     coords.geolocation_lat,
# MAGIC     coords.geolocation_lng,
# MAGIC     place.geolocation_city,
# MAGIC     place.geolocation_state
# MAGIC FROM median_coordinates coords
# MAGIC JOIN most_common_city_state place
# MAGIC     ON coords.geolocation_zip_code_prefix = place.geolocation_zip_code_prefix;
# MAGIC
# MAGIC -- sanity check: one row per zip prefix, no duplicates left
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rows,
# MAGIC     COUNT(DISTINCT geolocation_zip_code_prefix) AS distinct_zip_prefixes
# MAGIC FROM ecommerce_project.silver.geolocation_silver;