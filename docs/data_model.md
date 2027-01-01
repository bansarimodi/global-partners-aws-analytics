# Analytical Data Model

The Redshift warehouse uses a core schema for facts/dimensions and an analytics schema for curated business outputs. Business transformations occur in PySpark. Redshift is the serving and publication layer. Keys listed are logical uniqueness contracts enforced by ETL validation, not claims of physically enforced primary/foreign keys in Redshift.

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_ORDERS : "identified customer"
    DIM_RESTAURANT ||--o{ FACT_ORDERS : location
    DIM_DATE ||--o{ FACT_ORDERS : order_date
    FACT_ORDERS ||--|{ FACT_ORDER_ITEMS : contains
    DIM_PRODUCT ||--o{ FACT_ORDER_ITEMS : product
    FACT_ORDER_ITEMS ||--o{ FACT_ORDER_ITEM_OPTIONS : modifiers
    DIM_CUSTOMER ||--o{ CUSTOMER_CLV_DAILY : history
    DIM_CUSTOMER ||--o| CUSTOMER_CLV_CURRENT : current
```

Guests have a null customer key and remain in sales facts. The customer relationship applies only to identified customers.

| Core table | Grain | Key |
|---|---|---|
| fact_order_items | Valid order line | order_id, lineitem_id |
| fact_order_item_options | Valid distinct option row | option_id |
| fact_orders | Valid order | order_id |
| dim_customer | Identified customer | user_id |
| dim_product | Product category/name pair | product_id |
| dim_restaurant | Restaurant | restaurant_id |
| dim_date | Calendar day | date_key |

## Analytics marts

| Table | Grain / logical key |
|---|---|
| customer_clv_daily | user_id + snapshot_date |
| customer_clv_current | user_id |
| customer_rfm | user_id |
| customer_churn | user_id |
| sales_daily, sales_weekly, sales_monthly | period_start + restaurant_id + item_category + app_name |
| sales_order_daily, sales_order_weekly, sales_order_monthly | period_start + restaurant_id + app_name |
| loyalty_performance | latest_loyalty |
| loyalty_orders, loyalty_transaction_customer | is_loyalty |
| location_performance | restaurant_id |
| pricing_analysis | item_category + item_name |
| discount_summary | has_discount |
| holiday_performance | is_holiday |
| data_quality_summary | check_name |
| metric_definitions | metric |
| pipeline_control.publications | batch_id |

One order may contain multiple categories, so distinct order counts by category must **not** be summed across categories. Use sales_order_* or fact_orders for overall order counts and order-level averages. Daily customer CLV stores cumulative revenue and order count per customer-date rather than duplicating the customer dimension's latest state.
