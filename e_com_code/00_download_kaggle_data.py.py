# Databricks notebook source
# MAGIC %md
# MAGIC ## Get data from Kaggle

# COMMAND ----------

# Downloads the Olist Brazilian e-commerce dataset from Kaggle and unzips it
# straight into the bronze volume. Only needs to be run once, since Free
# Edition storage persists between sessions.
#
# Credentials setup:
# my kaggle.json (with real username/key) lives in the volume, not in this
# repo, so there is nothing sensitive in this file. this script reads that
# file's contents directly and sets them as env vars before importing
# kaggle, since the kaggle library reads credentials from the environment
# the moment it's imported.
 
# kaggle isn't preinstalled on serverless compute, so it needs installing
# in the notebook session before it can be imported
%pip install kaggle

import json
import os

# 1. Define path to kaggle.json in your Volume folder
CREDS_FILE = "/Volumes/ecommerce_project/bronze/raw_files/kaggle_creds/kaggle.json"

# 2. Read credentials from file
with open(CREDS_FILE, "r") as f:
    creds = json.load(f)

# 3. Set environment variables from file contents
os.environ["KAGGLE_USERNAME"] = creds["username"]
os.environ["KAGGLE_KEY"] = creds["key"]

# 4. Import kaggle AFTER setting environment variables
import kaggle

kaggle.api.authenticate()

# 5. Download dataset
DOWNLOAD_PATH = "/Volumes/ecommerce_project/bronze/raw_files"
kaggle.api.dataset_download_files(
    "olistbr/brazilian-ecommerce",
    path=DOWNLOAD_PATH,
    unzip=True,
)
# 5. Verify downloaded files
downloaded_files = [
    f for f in os.listdir(DOWNLOAD_PATH) if f != "kaggle_creds"
]
print(f"{len(downloaded_files)} files downloaded to {DOWNLOAD_PATH}:")
for f in downloaded_files:
    print(f" - {f}")

# COMMAND ----------

