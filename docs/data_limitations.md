# Data Limitations – Global Partners

The supplied restaurant data supports sales, customer, loyalty and location analysis. However, some business questions cannot be answered completely because of missing or incomplete source information.

## 1. Data Coverage

| Dataset | Records |
| --- | ---: |
| order_items | 203,519 |
| order_item_options | 193,017 |
| date_dim | 365 |

The transaction data covers **21 April 2020 to 21 February 2024**. All results are based on the supplied historical data, not live restaurant transactions.

## 2. Known Issues and How We Handle Them

| Finding | What we do |
| --- | --- |
| 17,808 missing user IDs in raw order items | Keep the sales as guest transactions. Exclude them from customer-level CLV, RFM and churn analysis. |
| 157,435 missing card references | Do not use card references to identify customers or in dashboard metrics. |
| One missing line item ID with zero quantity | Quarantine the invalid record. |
| 826 development records | Exclude test/development transactions from real business metrics. |
| 2,299 exact duplicate option rows | Remove duplicate copies in Silver. Keep distinct option records. |
| 294 deduplicated options without a retained valid order line | Quarantine these unmatched or excluded options. |
| 11 unusually large valid order lines | Flag as possible bulk orders. Keep them in revenue unless the business confirms they should be excluded. |
| 151 valid zero-price order lines | Keep these records. A zero price does not prove a discount was applied. |
| Holiday information only for 2023 | Generate a complete calendar for the transaction period, but mark holiday status outside 2023 as unknown. |

These counts describe the original supplied CSVs; they can change if the source data is updated.

## 3. Business and Metric Limitations

### Revenue calculation

The business dictionary describes item_price as a unit price. However, the CSV shows that the recorded price often increases in proportion to item quantity. For example, one Bacon Egg & Cheese is typically recorded at $5.99, while two are recorded at $11.98.

For this project, we treat recorded item_price as the total price of the item line instead of multiplying it by quantity again. This gives an observed revenue of $1,771,507.60 after cleaning. The assumption needs confirmation from the source owner before financial reporting.

Option charges are shown separately because it is not confirmed whether they are already included in item_price.

### Discount effectiveness

There is no reliable discount amount, promotion code or campaign history. All supplied option prices are nonnegative. Therefore, we cannot measure the actual impact of discounts on sales or customer behavior. Free items are not automatically considered discounts.

### Customer Lifetime Value (CLV)

CLV is calculated using the customer's total observed spending. It is not a prediction of future revenue or lifetime profit. Identified customers who bought before the dataset began may have additional spending that is not visible.

### Churn analysis

Customers with more than 45 days of inactivity are flagged as at risk, using the latest transaction date (21 February 2024) as the reference date. This is a business rule and does not confirm that the customer has permanently stopped purchasing.

### Loyalty analysis

The loyalty flag tells us the observed transaction status. It does not provide a full membership history or prove that the loyalty program caused higher spending.

### Holiday and seasonal analysis

Sales trends can be analyzed over the full transaction period. Holiday comparisons are limited to 2023, since other years have no supplied holiday calendar. Unknown dates are not treated as non-holidays.

### Profitability and location analysis

The dataset has no product cost or operating cost details, so profit and margin cannot be calculated. Restaurants are compared using restaurant_id; detailed geographic or market analysis would require additional location information.

## 4. Keys and Duplicate Options

The source SQL Server tables have no declared primary keys in the observed setup. We use the valid order ID and line item ID together as a logical key for order lines. Options do not have a reliable individual source ID, so exact duplicate rows are treated as repeated records and removed in Silver. We cannot prove whether every identical option is accidental or a genuine repeated customization. The raw snapshots preserve the original records for review.

## 5. Incremental Processing Limitation

The source has no reliable last-modified timestamp. creation_time_utc shows when an order was created, not when it was changed.

Each pipeline run therefore reads the full source snapshot. Logical keys and row hashes are used to identify changes, and Delta MERGE and Redshift MERGE apply incremental writes. This is snapshot-based change detection, not real-time CDC. A batch ID and completion timestamp are used to track successful runs.

## 6. Summary

The pipeline keeps the original data in Bronze, cleans and validates it in Silver, and publishes analytical results through Gold and Redshift. We do not invent missing values or report unavailable business metrics as facts. All assumptions are documented so that users can interpret the dashboard correctly.

See the [data quality report](data_quality_report.md) for detailed data profiling and reconciliation.
