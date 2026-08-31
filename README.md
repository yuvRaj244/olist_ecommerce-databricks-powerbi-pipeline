# Olist E-Commerce Analytics: From Raw Data to Boardroom Insights
### Databricks (PySpark, Delta Lake, Unity Catalog) to Power BI

---

## Executive Summary

**Context.** Raw multi-table e-commerce data is rarely ready for analysis in its original form. This project uses the Olist Brazilian E-Commerce dataset, which consists of 9 relational tables and approximately 1.3 million rows, to build a complete pipeline from unvalidated source files to an interactive Power BI reporting layer.

**Objective.** The aim was to build a governed, dimensionally modelled data warehouse using medallion architecture, and to support every transformation with evidence obtained through direct data profiling, instead of assuming the source data was already correct.

**Key Results:**
- Identified and corrected a CSV parsing defect that had silently corrupted 4,938 rows before any analysis was built on the affected table.
- Identified a customer identity conflict that inflated customer counts by approximately 3.5 percent, and standardized the model on the correct key.
- Quarantined 23 orders with logically impossible timestamps, preserving a full audit trail instead of deleting the affected records.
- Delivered a star schema semantic model supporting more than 16 DAX measures covering revenue, logistics performance, and customer sentiment.

---

## Data Architecture and Pipeline

**Data Sources.** Kaggle API, Olist Brazilian E-Commerce dataset. Nine CSV files covering orders, order items, payments, reviews, products, customers, sellers, and geolocation.

**ETL and Data Cleaning** (Bronze to Silver to Gold, built on Databricks):

| Issue Identified | Impact | Resolution |
|---|---|---|
| Multi-line review text broke CSV parsing | 4,938 phantom rows | Added `multiLine` and `escape` options to the Bronze ingestion step |
| Two separate customer identifiers in the source data | Approximately 3.5 percent inflation in customer counts | Standardized the model on `customer_unique_id` |
| Illogical order timestamps | 23 orders with a delivery date before the carrier pickup date | Original rows quarantined with an audit trail; the incorrect date was set to null |
| Noisy geolocation coordinates | Up to 746 distinct coordinate pairs recorded for a single zip code | Collapsed to one median coordinate per zip code, which is resistant to outlier readings |

**Data Model (ERD):**

![Schema](power%20bi/schema.png)

The model is structured as a fact constellation. Two fact tables, `Fact_Order_Items` and `Fact_Order_Reviews`, sit at two different grains and share the `Dim_Date` and `Dim_Customer` dimensions. This structure was chosen because combining both fact tables into a single table would have caused row duplication, since one order can contain several line items but typically has only one review.

---

## Screenshots

**Executive Summary**

![Executive Summary](power%20bi/executive_summary.png)

**Deep-Dive Analytical Page**

![Analysis](power%20bi/analysis.png)

**Seller Detail (Drillthrough)**

![Seller Detail Drilldown](power%20bi/drilldown.png)

---

## DAX Highlights and Analytics

**Revenue:**
- `Net Order Value`: combines product price and freight value.
- `Average Order Value` and `Total Freight`.
- `Revenue YoY Growth %` and `Revenue Rolling 30 Day Avg`, which presents the trend on the same scale as daily revenue for easier comparison.

**Logistics:**
- `Avg Fulfillment Lag Hours`: measures the time between order approval and carrier pickup.
- `Freight Drag Ratio %`: measures shipping cost as a proportion of total order value.
- `Avg Delivery Delay Days (When Late)`.
- `Delay Bucket`, a calculated column used to group orders by how late they were delivered, supporting the analysis of delivery delay against customer satisfaction.

**Customer and Seller:**
- `Average Review Score` and `Avg Review Score (On-Time)`.
- `Seller Quality Score (Freight + Fulfillment)`: a percentile-based composite score. This measure is limited to freight cost and fulfillment speed, since review scores could not be reliably attributed to individual sellers at the grain of the source data.
- `Order Review Score`, a calculated column that resolves the 547 orders with more than one review by selecting the most recently submitted review.

**Report Pages:** Executive Summary (key performance indicators, revenue trend, category treemap, and a geographic revenue map), Deep-Dive (decomposition tree, seller performance scorecard, and delay-versus-satisfaction analysis), and Seller Detail (a drillthrough page presenting order-level evidence for an individual seller).
