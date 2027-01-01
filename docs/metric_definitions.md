# KPI and Business Metric Definitions

**Analysis anchor:** AUTO uses the maximum observed order date (2024-02-21 for the supplied data); TODAY uses the current UTC date. Customer indicators must use the same anchor. Historical CLV here means observed cumulative revenue, not forecasted lifetime profit.

| Metric | Formula / interpretation | Grain / table |
|---|---|---|
| Line revenue | Recorded item_price, treated as extended line total (assumption) | fact_order_items |
| Order revenue | Sum of line revenue for order_id | fact_orders |
| Option charges | Sum of option_price × option_quantity; reported separately | fact_order_item_options |
| Average order value | SUM(order_revenue) / COUNT(orders) | fact_orders; sales_order_* |
| Lifetime revenue (CLV) | SUM(order_revenue) over identified customer's observed history | customer_clv_current |
| Daily CLV | Cumulative sum of daily spend from first observed date through as-of date, including inactive days | customer_clv_daily |
| CLV tier | NTILE(5) ordered by lifetime revenue descending (user_id tie-breaker); bucket 1 high, 2–4 medium, 5 low | customer_clv_current |
| Recency | Days between analysis anchor and latest order; smaller is more recent | customer_rfm |
| Frequency | Orders in last 90 days including anchor date | customer_rfm |
| Monetary | Revenue in same 90-day window | customer_rfm |
| RFM scores | Relative 1–5 percent-rank scores; reverse recency ranking, zero frequency/spend score 1 | customer_rfm |
| New customer | Last order ≤30 days and lifetime order count =1 | customer_rfm |
| VIP | Recent ≤30 days; frequency ≥max(2, active-customer 75th percentile), monetary ≥75th percentile | customer_rfm |
| RFM churn-risk segment | Recency >45 days and frequency ≤1 | customer_rfm |
| At risk (churn flag) | Recency >45 days; not a predictive model | customer_churn |
| Avg order gap | Average date difference between consecutive observed orders | customer_churn |
| Spend change | (recent 90-day spend − prior 90-day spend) / prior spend ×100; null if prior spend =0 | customer_churn |
| Sales trends | SUM line revenue by daily/weekly/monthly period, location, category and app | sales_daily/weekly/monthly |
| Loyalty transaction metrics | Order count, revenue, AOV grouped by order loyalty flag | loyalty_orders |
| Loyalty customer metrics | Per-customer average spend, average orders, repeat purchase rate within transaction loyalty cohort | loyalty_transaction_customer |
| Loyalty lifetime cohort | Group customers by latest observed loyalty flag, compare avg CLV, avg orders, repeat rates | loyalty_performance |
| Repeat purchase rate | Share of identified customers with more than one order in the relevant cohort | loyalty/location marts |
| Location revenue rank | Dense rank descending by revenue | location_performance |
| Orders per day | Order count / inclusive days between first and last observed order | location_performance |
| Orders per week | Orders per day ×7 | location_performance |
| Effective average unit price | SUM recorded line revenue / SUM item_quantity for product/category | pricing_analysis |
| Discount indicator | Any associated option price <0 | discount_summary |
| Holiday comparison | Revenue and orders grouped by known holiday status; average daily revenue uses known dates as denominator | holiday_performance |

## Interpretation safeguards

- Guest orders contribute to sales and locations but not identified-customer CLV/RFM/churn.
- Item-price semantics must be confirmed; option charges may be embedded in recorded line totals. Keep them separate.
- Loyalty cohort comparisons are observational and do not prove membership caused increased spending. Transaction status groups can overlap when a customer changes status.
- RFM churn-risk segment and churn flag are related but intentionally different: the latter requires inactivity alone.
- No observed negative option prices, promotion dates, reference undiscounted prices or costs. Discount causal impact, before/after, gross-to-net and profitability are not measurable.
- Outside 2023, holiday status is unknown; compare known 2023 days only.
- Large valid orders are flagged, not excluded without approval.
- Product-category counts are non-additive across categories; use order-grain marts for totals.
