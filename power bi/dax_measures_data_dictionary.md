# DAX Measure Data Dictionary
### E-Commerce Analytics Semantic Model — `_Measures` table

Last updated: Phase 1 (Data Modeling & DAX Measures)

---

## Quick reference

| # | Measure Name | Category | Business Definition | Format |
|---|---|---|---|---|
| 1 | Total Revenue | Revenue & Sales | Sum of product price across all order items | Currency |
| 2 | Total Freight | Revenue & Sales | Sum of shipping cost collected across all order items | Currency |
| 3 | Net Order Value | Revenue & Sales | Total order value including both product price and freight | Currency |
| 4 | Order Count | Revenue & Sales | Number of distinct orders (not line items) | Whole Number |
| 5 | Average Order Value | Revenue & Sales | Average value of a single order, price + freight combined | Currency |
| 6 | Revenue YoY Growth % | Time Intelligence | Percentage change in revenue vs. the same period last year | Percentage |
| 7 | Revenue Rolling 30 Days | Time Intelligence | Trailing 30-day revenue, smoothed for trend lines | Currency |
| 8 | Freight Drag Ratio % | Logistics | Share of total order value consumed by shipping cost | Percentage |
| 9 | Avg Fulfillment Lag Hours | Logistics | Average time from order approval to carrier pickup | Decimal (hrs) |
| 10 | Delivery Delay Rate % | Logistics | Share of orders delivered later than the estimated date | Percentage |
| 11 | Avg Delivery Delay Days (When Late) | Logistics | Average number of days late, among only the late orders | Decimal (days) |
| 12 | Average Review Score | Customer | Mean star rating (1–5) across all reviews | Decimal |
| 13 | Avg Review Score (Delayed) | Customer | Mean review score for orders delivered late | Decimal |
| 14 | Avg Review Score (On-Time) | Customer | Mean review score for orders delivered on time or early | Decimal |
| 15 | Avg Feedback Latency Hours | Customer | Average time between a review being posted and answered | Decimal (hrs) |
| 16 | Repeat Customer Rate % | Customer | Share of customers who have placed more than one order | Percentage |
| 17 | Seller Quality Score (Freight + Fulfillment) | Seller Ops | Composite ranking of sellers on shipping cost and speed | Decimal (0–1) |

---

## Detailed entries

### 1. Total Revenue
- **Definition:** The sum of the `price` field across every order item — the core top-line number every other revenue measure is built from.
- **Source:** `fact_order_items[price]`
- **DAX:** `SUM(fact_order_items[price])`
- **Notes:** Does not include freight. See Net Order Value for the combined figure.

### 2. Total Freight
- **Definition:** Total shipping cost collected across all order items.
- **Source:** `fact_order_items[freight_value]`
- **DAX:** `SUM(fact_order_items[freight_value])`

### 3. Net Order Value (NOV)
- **Definition:** True total order value — product price plus freight, matching the project blueprint's NOV KPI.
- **Source:** Derived from Total Revenue + Total Freight
- **DAX:** `[Total Revenue] + [Total Freight]`

### 4. Order Count
- **Definition:** Distinct number of orders. Intentionally not a row count, since one order can span multiple line items in `fact_order_items` — counting rows would overstate true order volume.
- **Source:** `fact_order_items[order_id]`
- **DAX:** `DISTINCTCOUNT(fact_order_items[order_id])`

### 5. Average Order Value (AOV)
- **Definition:** Net Order Value divided by Order Count — indicates whether growth is driven by more orders or bigger baskets.
- **DAX:** `DIVIDE([Net Order Value], [Order Count])`
- **Notes:** Uses `DIVIDE()`, not `/`, so it returns blank instead of an error on a zero-order filter context.

### 6. Revenue YoY Growth %
- **Definition:** Percentage change between this period's revenue and the same period one year prior.
- **DAX:**
  ```dax
  VAR CurrentRevenue = [Total Revenue]
  VAR PriorYearRevenue = CALCULATE([Total Revenue], SAMEPERIODLASTYEAR(dim_date[full_date]))
  RETURN DIVIDE(CurrentRevenue - PriorYearRevenue, PriorYearRevenue)
  ```
- **Dependency:** Requires `dim_date` to be marked as the official Date Table in Model view, or `SAMEPERIODLASTYEAR` will not calculate correctly.

### 7. Revenue Rolling 30 Days
- **Definition:** Trailing 30-day revenue total, used to smooth daily volatility on trend charts.
- **DAX:** `CALCULATE([Total Revenue], DATESINPERIOD(dim_date[full_date], MAX(dim_date[full_date]), -30, DAY))`

### 8. Freight Drag Ratio %
- **Definition:** Blueprint KPI — the proportion of every order dollar that goes to shipping rather than the product itself.
- **DAX:** `DIVIDE([Total Freight], [Net Order Value])`

### 9. Avg Fulfillment Lag Hours
- **Definition:** Average hours between order approval and the carrier picking up the package.
- **Source:** `fact_order_items[fulfillment_lag_hours]`
- **DAX:** `AVERAGE(fact_order_items[fulfillment_lag_hours])`
- **Notes:** This column was floored at 0 during the silver-layer cleaning (Check B fix), so it never averages in a nonsensical negative value from the approval-lag quirk discovered during data validation.

### 10. Delivery Delay Rate %
- **Definition:** Share of orders delivered after their estimated delivery date.
- **Source:** `fact_order_reviews[delivery_delay_days]`
- **DAX:**
  ```dax
  VAR TotalReviewedOrders = COUNTROWS(fact_order_reviews)
  VAR LateOrders = CALCULATE(COUNTROWS(fact_order_reviews), fact_order_reviews[delivery_delay_days] > 0)
  RETURN DIVIDE(LateOrders, TotalReviewedOrders)
  ```
- **⚠ Caveat:** Uses `fact_order_reviews` as the base, since `delivery_delay_days` was only computed there, not on `fact_order_items`. This is a reasonable proxy for order-level delay rate (most orders have one review), but it excludes the small number of orders with no review attached.

### 11. Avg Delivery Delay Days (When Late)
- **Definition:** Among only the orders that were actually late, how late were they on average (in days).
- **DAX:** `CALCULATE(AVERAGE(fact_order_reviews[delivery_delay_days]), fact_order_reviews[delivery_delay_days] > 0)`
- **Notes:** Deliberately filtered to `> 0`. Averaging all rows (including early deliveries as negative numbers) would understate true lateness.

### 12. Average Review Score
- **Definition:** Mean star rating across all reviews, 1–5 scale.
- **Source:** `fact_order_reviews[review_score]`
- **DAX:** `AVERAGE(fact_order_reviews[review_score])`

### 13 & 14. Avg Review Score (Delayed) / (On-Time)
- **Definition:** Splits average review score by whether the order was delivered late or on time — this is the concrete implementation of the blueprint's "Review Sentiment vs. Delay" KPI. Meant to be shown side by side; the gap between them is the actual finding.
- **DAX (Delayed):** `CALCULATE(AVERAGE(fact_order_reviews[review_score]), fact_order_reviews[delivery_delay_days] > 0)`
- **DAX (On-Time):** `CALCULATE(AVERAGE(fact_order_reviews[review_score]), fact_order_reviews[delivery_delay_days] <= 0)`

### 15. Avg Feedback Latency Hours
- **Definition:** Average time between a customer posting a review and it being answered — a service responsiveness signal.
- **Source:** `fact_order_reviews[feedback_latency_hours]`
- **DAX:** `AVERAGE(fact_order_reviews[feedback_latency_hours])`

### 16. Repeat Customer Rate %
- **Definition:** Share of customers who have placed more than one order — a loyalty/retention signal, using the flag built directly into `Dim_Customer`.
- **Source:** `dim_customer[is_repeat_customer]`
- **DAX:**
  ```dax
  VAR TotalCustomers = COUNTROWS(dim_customer)
  VAR RepeatCustomers = CALCULATE(COUNTROWS(dim_customer), dim_customer[is_repeat_customer] = TRUE())
  RETURN DIVIDE(RepeatCustomers, TotalCustomers)
  ```

### 17. Seller Quality Score (Freight + Fulfillment)
- **Definition:** Composite ranking of sellers based on shipping cost and fulfillment speed, using percentile rank rather than min-max scaling (more robust to a single outlier seller skewing the scale). A higher score means a better-performing seller.
- **DAX:**
  ```dax
  VAR FreightRankPercentile = DIVIDE(RANKX(ALL(dim_seller), CALCULATE(AVERAGE(fact_order_items[freight_value])), , ASC), COUNTROWS(ALL(dim_seller)))
  VAR FulfillmentRankPercentile = DIVIDE(RANKX(ALL(dim_seller), CALCULATE(AVERAGE(fact_order_items[fulfillment_lag_hours])), , ASC), COUNTROWS(ALL(dim_seller)))
  RETURN 1 - ((FreightRankPercentile + FulfillmentRankPercentile) / 2)
  ```
- **⚠ Caveat:** Named honestly as "Freight + Fulfillment" rather than a full 3-factor score, because review score could not be included. `fact_order_reviews` has no `seller_key` — Olist reviews are per-order, not per-seller, and one order can involve multiple sellers. Including review would require a many-to-many bridge table (`fact_order_items[order_id]` ↔ `fact_order_reviews[order_id]`) that has not been built. Documented here as a known scope decision, not an oversight.

---

## Model dependencies this dictionary assumes

- `dim_date` is marked as the official Date Table (required for measures #6–7)
- All 6 relationships in the model are Active, single-direction, dimension → fact
- `dim_customer[is_repeat_customer]` and `fact_order_items[fulfillment_lag_hours]` were computed during the silver layer, not in DAX — see the silver-layer scripts for their source logic
