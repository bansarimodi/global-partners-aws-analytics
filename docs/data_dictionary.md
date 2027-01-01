# Data Dictionary – Global Partners

This document explains the source columns and the important tables created for restaurant analytics.

## 1. Source Tables

| Table | Records | What it contains |
| --- | ---: | --- |
| order_items | 203,519 | Items purchased in restaurant orders |
| order_item_options | 193,017 | Add-ons and customizations for each item |
| date_dim | 365 | Calendar and holiday details for 2023 |

Column names are converted to lowercase in Glue. The data types below describe the intended meaning of each column.

### order_items

Each row represents one item line in an order, which may contain more than one quantity.

| Column | Data Type | Description |
| --- | --- | --- |
| app_name | String | Application or channel used to place the order |
| restaurant_id | String | Unique identifier of the restaurant |
| creation_time_utc | Timestamp | Date and time the order was created, in UTC |
| order_id | String | Identifier of the order |
| user_id | String | Customer identifier; missing for guest orders |
| printed_card_number | String | Card reference; not used in the analytics |
| is_loyalty | Boolean | Whether the order is marked as a loyalty transaction |
| currency | String | Currency used for the transaction |
| lineitem_id | String | Identifier of an individual order line |
| item_category | String | Product category |
| item_name | String | Name of the purchased item |
| item_price | Decimal | Recorded price of the item line; treated as line revenue in this project |
| item_quantity | Integer | Quantity purchased on the item line |

**Logical key:** `order_id + lineitem_id`. It identifies each valid order line after cleaning. Multiple items can belong to the same order.

### order_item_options

Each row represents an add-on or customization for an order item.

| Column | Data Type | Description |
| --- | --- | --- |
| order_id | String | Identifier of the parent order |
| lineitem_id | String | Identifier of the item to which the option belongs |
| option_group_name | String | Group or category of the customization |
| option_name | String | Name of the selected option |
| option_price | Decimal | Recorded price of the option |
| option_quantity | Integer | Quantity of the selected option |

**Join key:** `order_id + lineitem_id` links options to order items. This combination is not unique in the options table because one item may have several options. Exact duplicate option rows are removed in Silver, and a hash-based identifier is created for each distinct option record.

### date_dim

Each row represents one calendar day.

| Column | Data Type | Description |
| --- | --- | --- |
| date_key | Date | Calendar date (source format DD-MM-YYYY) |
| year | Integer | Calendar year |
| month | Integer | Month number (1–12) |
| week | Integer | Week number |
| day_of_week | String | Name of the day |
| is_weekend | Boolean | Whether the date is a weekend |
| is_holiday | Boolean | Whether the source marks the date as a holiday |
| holiday_name | String | Name of the holiday, if available |

**Logical key:** `date_key`. The source covers only 2023. Silver extends the calendar to cover all transaction dates, while holiday status outside 2023 remains unknown.

## 2. Silver and Redshift Core Tables

| Table | One row represents | Logical key |
| --- | --- | --- |
| fact_orders | One valid order | order_id |
| fact_order_items | One valid item line | order_id + lineitem_id |
| fact_order_item_options | One distinct, matched option record | option_id |
| dim_customer | One identified customer | user_id |
| dim_product | One product name and category combination | product_id |
| dim_restaurant | One restaurant | restaurant_id |
| dim_date | One calendar day | date_key |

These are logical keys used by the pipeline, not necessarily primary key constraints in the source database.

### Important calculated columns

| Column | Meaning |
| --- | --- |
| order_date | Date extracted from the order timestamp |
| line_revenue | Recorded item_price, assumed to be the total price of the line |
| order_revenue | Sum of line revenue for an order |
| effective_unit_price | Line revenue divided by item quantity |
| option_charge | Option price multiplied by option quantity; reported separately |
| total_quantity | Total item quantity in an order |
| bulk_flag | Flags large order lines (quantity ≥ 50 or line price ≥ $1,000) |
| has_discount | Whether a linked option has a negative price; a possible discount indicator only |
| has_paid_option | Whether a linked option has a positive price |
| latest_loyalty | Latest observed loyalty status for a customer |
| holiday_known | Whether holiday information is available for that date |

## 3. Gold and Redshift Analytics Tables

The `analytics` schema contains 19 tables. The tables below explain their purpose, grain (what each row represents) and the most important fields. Similar daily, weekly and monthly tables are grouped together.

| Table | Logical grain or key | Important fields and purpose |
| --- | --- | --- |
| customer_clv_daily | user_id + snapshot_date | daily_spend, daily_orders, cumulative_clv, cumulative_orders — customer spending over time |
| customer_clv_current | user_id | clv, clv_tier, lifetime_orders, first_order_date, last_order_date, latest_loyalty, as_of_date |
| customer_rfm | user_id | recency, frequency, monetary, r_score, f_score, m_score, rfm_score, segment |
| customer_churn | user_id | recency, avg_gap_days, monetary, previous_spend, spend_change_pct, at_risk |
| sales_daily / sales_weekly / sales_monthly | period_start + restaurant_id + item_category + app_name | revenue, distinct orders, quantity by product category |
| sales_order_daily / sales_order_weekly / sales_order_monthly | period_start + restaurant_id + app_name | revenue, orders, avg_order_value at order grain |
| loyalty_performance | latest_loyalty | customers, lifetime_revenue, avg_clv, avg_orders, avg_repeat_orders, repeat_purchase_rate |
| loyalty_orders | is_loyalty | orders, revenue, avg_order_value by the transaction loyalty flag |
| loyalty_transaction_customer | is_loyalty | customers, avg_spend_per_customer, avg_orders_per_customer, avg_repeat_orders, repeat_purchase_rate |
| location_performance | restaurant_id | revenue, orders, avg_order_value, avg_order_quantity, identified_customers, repeat_customer_rate, revenue_rank, orders_per_day, orders_per_week |
| pricing_analysis | item_category + item_name | line_items, revenue, quantity, recorded_option_charges, paid_option_lines, effective_avg_unit_price |
| discount_summary | has_discount | orders, revenue, recorded_option_charges, orders_with_paid_options, has_observations; gross_revenue and profit unavailable |
| holiday_performance | is_holiday | revenue, orders, calendar_days, avg_daily_revenue for known holiday dates |
| data_quality_summary | check_name | record_count for published validation checks |
| metric_definitions | metric | interpretation and business limitations |

### Gold field definitions

| Field | Simple meaning |
| --- | --- |
| snapshot_date | Calendar date for a customer's historical CLV value |
| daily_spend / daily_orders | Revenue and number of orders on that date |
| cumulative_clv | Total recorded customer spending up to the snapshot date |
| cumulative_orders | Total customer orders up to the snapshot date |
| clv_tier | High (top fifth), Medium (middle three fifths) or Low (bottom fifth) of identified customers by observed CLV |
| recency | Days since customer's last order at the reference date |
| frequency / monetary | Order count and spending in the last 90 days |
| r_score / f_score / m_score | Relative scores from 1 (low) to 5 (high) |
| rfm_score | Combined three RFM scores |
| segment | New Customer, VIP, Churn Risk or Other |
| avg_gap_days | Average days between consecutive observed customer orders |
| previous_spend | Spending in the preceding 90-day period |
| spend_change_pct | Percentage change from previous 90-day spend; unknown if previous spend was zero |
| at_risk | True when recency is strictly more than 45 days |
| period_start | Start of the daily, weekly or monthly reporting period |
| avg_order_value | Mean revenue per valid order |
| revenue_rank | Restaurant rank by total recorded revenue |
| repeat_customer_rate | Share of identified customers with more than one order at a restaurant |
| effective_avg_unit_price | Total recorded product revenue divided by quantity |
| avg_daily_revenue | Revenue divided by known calendar days in the holiday group |
| record_count | Number of records measured by a quality check |

The separate `pipeline_control.publications` table records batch_id, run_id, as_of_date and published_at. It is a tracking table rather than one of the 19 analytical outputs.

An order may contain multiple product categories. For overall orders or average order value, use order-level tables instead of adding category-level order counts.

## 4. Main Business Metrics

| Metric | Simple definition |
| --- | --- |
| Total orders | Count of distinct valid orders |
| Total revenue | Sum of recorded line revenue |
| Average order value | Total revenue divided by total orders |
| Customer Lifetime Value (CLV) | Total observed revenue from an identified customer |
| Recency | Days since a customer's last order |
| Frequency | Number of orders in the last 90 days of the analysis period |
| Monetary | Customer spending in the same 90-day period |
| Churn indicator | Customer has not ordered for more than 45 days |
| Repeat purchase rate | Percentage of identified customers with more than one order within the relevant group |

CLV is historical spending, not predicted future profit. Guest orders are included in sales metrics but excluded from identified-customer metrics.

## 5. Pipeline Tracking Columns

| Column | Purpose |
| --- | --- |
| ingestion_timestamp | When data is ingested into Bronze |
| _record_key / _key | Record identifier used for matching during Delta processing |
| _row_hash / row_hash / _hash | Content fingerprint used to detect changed data |
| batch_id | Identifies a source extraction batch |
| run_id | Identifies a Gold processing attempt |
| as_of_date | Reference date used for historical analysis |
| published_at | Time the batch was successfully published to Redshift |

For more detail, see the [data model](data_model.md), [metric definitions](metric_definitions.md) and [data limitations](data_limitations.md).
