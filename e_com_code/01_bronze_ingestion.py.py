# Databricks notebook source
# MAGIC %md
# MAGIC #Bronze Layer

# COMMAND ----------

# resets the bronze schema by dropping every table currently in it.
# doesn't touch the volume, so the raw CSVs stay put -- just clears out
# whatever got created before things went wrong, so 01_bronze_ingestion.py
# can run clean

BRONZE_CATALOG = "ecommerce_project"
BRONZE_SCHEMA = "bronze"

tables_in_bronze = spark.sql(f"SHOW TABLES IN {BRONZE_CATALOG}.{BRONZE_SCHEMA}").collect()

for row in tables_in_bronze:
    table_name = row["tableName"]
    full_name = f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.{table_name}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    print(f"dropped {full_name}")

print("done -- bronze schema should be empty now")

# COMMAND ----------

# 01_bronze_ingestion.py
#
# Loads the 9 raw Olist CSVs (already sitting in the bronze volume after
# running 00_download_kaggle_data.py) into Bronze Delta tables.
#
# Nothing gets cleaned or transformed here on purpose. Bronze should be an
# exact copy of the source data, just with two extra columns so I can trace
# every row back to the file and time it was loaded from. Actual cleaning
# happens later in the silver layer.
#
# CSV read options, and why they're here:
# the first version of this script only used header + inferSchema, which
# broke on order_reviews_raw. that file has free-text customer reviews,
# and some reviews span multiple lines inside a single quoted field
# (confirmed by looking at the raw file on Kaggle). Spark's default CSV
# reader assumes one row = one line, so it split those multi-line reviews
# into extra rows and shifted every column after them sideways. adding
# multiLine and escape below fixes that. applying it to all 9 files
# instead of just the one broken one, since it doesn't change anything
# for files that don't need it, and protects against the same bug showing
# up somewhere I haven't noticed yet.

from pyspark.sql.functions import current_timestamp, lit

# path to the volume where the raw Kaggle CSVs were downloaded
RAW_VOLUME_PATH = "/Volumes/ecommerce_project/bronze/raw_files"

# target catalog and schema for the bronze tables
BRONZE_CATALOG = "ecommerce_project"
BRONZE_SCHEMA = "bronze"

# maps each source CSV to the table name it becomes. using a dict instead of
# writing out 9 separate read/write blocks keeps this short and makes it
# obvious which file goes where
FILE_TO_TABLE_MAP = {
    "olist_customers_dataset.csv": "customers_raw",
    "olist_geolocation_dataset.csv": "geolocation_raw",
    "olist_order_items_dataset.csv": "order_items_raw",
    "olist_order_payments_dataset.csv": "order_payments_raw",
    "olist_order_reviews_dataset.csv": "order_reviews_raw",
    "olist_orders_dataset.csv": "orders_raw",
    "olist_products_dataset.csv": "products_raw",
    "olist_sellers_dataset.csv": "sellers_raw",
    "product_category_name_translation.csv": "product_category_translation_raw",
}

# --- load each CSV and write it out as a bronze delta table ---

for source_file, table_name in FILE_TO_TABLE_MAP.items():

    file_path = f"{RAW_VOLUME_PATH}/{source_file}"

    # header=True because the Olist files have column names in row 1.
    # inferSchema=True is fine at this stage since types get locked down
    # properly in silver, not here.
    # multiLine=True lets a quoted field span more than one physical line
    # instead of Spark treating the line break as a new row.
    # escape='"' handles quote characters that appear inside the text
    # itself, so they don't get mistaken for the end of the field.
    raw_df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .option("multiLine", "true")
        .option("escape", "\"")
        .load(file_path)
    )

    # audit columns -- lets me trace any row back to exactly which file and
    # ingestion run it came from
    bronze_df = (
        raw_df
        .withColumn("_ingestion_timestamp", current_timestamp())
        .withColumn("_source_file_name", lit(source_file))
    )

    target_table = f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.{table_name}"

    # overwrite is fine here since this is a one-time load of a static
    # Kaggle dataset. a pipeline with files arriving daily would need
    # append or merge instead
    bronze_df.write.format("delta").mode("overwrite").saveAsTable(target_table)

    print(f"loaded {source_file} -> {target_table} ({bronze_df.count()} rows)")

# --- sanity check ---
# row count on every bronze table before moving on to silver. if any of
# these are 0, the loop above silently failed for that file

for table_name in FILE_TO_TABLE_MAP.values():
    full_name = f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.{table_name}"
    row_count = spark.table(full_name).count()
    print(f"{full_name}: {row_count} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC #OLd Code

# COMMAND ----------

# 01_bronze_ingestion.py
#
# Loads the 9 raw Olist CSVs (already sitting in the bronze volume after
# running 00_download_kaggle_data.py) into Bronze Delta tables.
#
# Nothing gets cleaned or transformed here on purpose. Bronze should be an
# exact copy of the source data, just with two extra columns so I can trace
# every row back to the file and time it was loaded from. Data cleaning will be
# done in Silver layer

from pyspark.sql.functions import current_timestamp, lit

# path to the volume where the raw Kaggle CSVs were downloaded
RAW_VOLUME_PATH = "/Volumes/ecommerce_project/bronze/raw_files"

# target catalog and schema for the bronze tables
BRONZE_CATALOG = "ecommerce_project"
BRONZE_SCHEMA = "bronze"

# maps each source CSV to the table name it becomes. using a dict instead of
# writing out 9 separate read/write blocks keeps this short and makes it
# obvious which file goes where
FILE_TO_TABLE_MAP = {
    "olist_customers_dataset.csv": "customers_raw",
    "olist_geolocation_dataset.csv": "geolocation_raw",
    "olist_order_items_dataset.csv": "order_items_raw",
    "olist_order_payments_dataset.csv": "order_payments_raw",
    "olist_order_reviews_dataset.csv": "order_reviews_raw",
    "olist_orders_dataset.csv": "orders_raw",
    "olist_products_dataset.csv": "products_raw",
    "olist_sellers_dataset.csv": "sellers_raw",
    "product_category_name_translation.csv": "product_category_translation_raw",
}

# --- load each CSV and write it out as a bronze delta table ---

for source_file, table_name in FILE_TO_TABLE_MAP.items():

    file_path = f"{RAW_VOLUME_PATH}/{source_file}"

    # header=True because the Olist files have column names in row 1.
    # inferSchema=True is fine at this stage since types get locked down
    # properly in silver, not here
    raw_df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "true")
        .load(file_path)
    )

    # audit columns -- lets me trace any row back to exactly which file and
    # ingestion run it came from
    bronze_df = (
        raw_df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("source_file_name", lit(source_file))
    )

    target_table = f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.{table_name}"

    # overwrite is fine here since this is a one-time load of a static
    # Kaggle dataset. a pipeline with files arriving daily would need
    # append or merge instead
    bronze_df.write.format("delta").mode("overwrite").saveAsTable(target_table)

    print(f"loaded {source_file} -> {target_table} ({bronze_df.count()} rows)")

# --- sanity check ---
# row count on every bronze table before moving on to silver. if any of
# these are 0, the loop above silently failed for that file

for table_name in FILE_TO_TABLE_MAP.values():
    full_name = f"{BRONZE_CATALOG}.{BRONZE_SCHEMA}.{table_name}"
    row_count = spark.table(full_name).count()
    print(f"{full_name}: {row_count} rows")

# COMMAND ----------

