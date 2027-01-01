# Data dictionary

| Layer/table | Grain | Logical key |
|---|---|---|
| SQL Server order_items | Order line | order_id + lineitem_id (candidate) |
| SQL Server order_item_options | Option record | No stable natural unique key |
| SQL Server date_dim | Calendar date | date_key |
| Silver fact_order_items | Valid order line | order_id + lineitem_id |
| Silver fact_orders | Valid order | order_id |
| Silver fact_order_item_options | Clean option record | option_id (row hash) |
| Silver dim_customer | Identified customer | user_id |
| Silver dim_product | Product/category combination | product_id |
| Silver dim_restaurant | Restaurant/location | restaurant_id |
| Silver dim_date | Calendar date | date_key |
| Gold customer_clv_daily | Customer per date | user_id + snapshot_date |
| Gold customer_clv_current | Customer | user_id |
| Gold customer_rfm | Customer | user_id |
| Gold customer_churn | Customer | user_id |
| Gold sales_daily/weekly/monthly | Period by restaurant, category, app | period_start + restaurant_id + item_category + app_name |

Revenue assumption: recorded item_price appears to be extended line revenue. Option charges remain separate. Guests count toward sales but not identified-customer metrics. Holidays are known only for supplied 2023 dates. Discount effectiveness and profit are not measurable with the supplied fields. Refer to analytics.metric_definitions for the operational definitions.
