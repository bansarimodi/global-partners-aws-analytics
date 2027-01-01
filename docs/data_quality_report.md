# Data Quality Report – Global Partners

This report summarizes the findings from profiling the three supplied CSV files and explains how the pipeline handles each issue. The original CSVs were profiled again and the aggregate results matched the saved source profile.

## 1. Source Data Overview

| Dataset | Rows | Columns | Exact duplicate rows |
| --- | ---: | ---: | ---: |
| order_items | 203,519 | 13 | 0 |
| order_item_options | 193,017 | 6 | 2,299 |
| date_dim | 365 | 8 | 0 |

The duplicate count excludes the first copy of each repeated row. Counts in this report describe the supplied historical dataset, not fixed limits for future batches.

## 2. Missing Value Analysis

| Table | Column | Missing rows | How we handle it |
| --- | --- | ---: | --- |
| order_items | user_id | 17,808 | Retain sales as guest transactions. Exclude guests from individual customer metrics. |
| order_items | printed_card_number | 157,435 | Do not use the card reference in analytics. |
| order_items | lineitem_id | 1 | Quarantine the invalid item line. |
| order_items | item_category | 1 | Use an unknown category if the record is otherwise valid. |
| order_items | item_name | 1 | Use an unknown product name if the record is otherwise valid. |
| date_dim | holiday_name | 353 | Expected on non-holiday dates. Keep the missing value. |

All other columns have zero parsed null values in the original CSV files. Missing values appear as empty strings in some SQL Server imports; Silver standardizes blank strings before applying the rules.

## 3. Data Quality Checks and Cleaning Rules

| Check | Observed count | Rule |
| --- | ---: | --- |
| Development/test records | 826 | Exclude from business facts; retain for audit. |
| Invalid non-development order lines | 1 | Quarantine missing required keys, invalid dates, nonpositive quantities, missing/negative item prices or unsupported currency. |
| Duplicate valid order-line keys | 0 | Require order_id + lineitem_id to be unique after cleaning. |
| Exact duplicate option rows | 2,299 | Remove exact copies from Silver. |
| Invalid option rows | 0 | Quarantine records with missing required option fields or invalid quantities. |
| Deduplicated options without a valid retained line | 294 | Quarantine unmatched/excluded options. |
| Large valid order lines | 11 | Flag quantity ≥ 50 or line price ≥ $1,000; keep unless business approves exclusion. |
| Valid zero-price lines | 151 | Retain; a zero price is not evidence of discount. |
| Negative option prices | 0 | No observed evidence of the negative-price discount indicator. |
| Dates with supplied holiday information | 365 | Generate full transaction calendar; preserve unknown holiday status outside 2023. |

Bronze keeps the original source snapshots. Silver applies the quality rules and writes quarantine records and the data quality summary. Gold publishes the summary to `analytics.data_quality_summary` in Redshift.

### Key observations

- **99.59% of order lines retained:** 202,692 valid records from 203,519 source rows.
- **98.66% of option rows retained:** 190,424 matched records from 193,017 source rows.
- **8.75% of raw item rows are missing a customer ID:** do not drop these transactions from sales.
- **26.03% of transaction calendar dates have known holiday status:** the rest remain unknown.

These percentages use the original source counts or generated calendar size as the denominator.

## 4. Logical Keys and Relationships

| Table | Logical key or relationship |
| --- | --- |
| order_items | order_id + lineitem_id for every valid order line |
| order_item_options | order_id + lineitem_id links to the parent line; multiple options may share the key |
| date_dim | date_key identifies each calendar day |

Options are first aggregated to the order-line level before being joined to the sales fact. This prevents repeated order-item revenue when one item has multiple options.

## 5. Source-to-Silver Reconciliation

### Order items

| Step | Rows |
| --- | ---: |
| Raw order items | 203,519 |
| Less: development records | 826 |
| Less: invalid non-development lines | 1 |
| Valid order items | **202,692** |

### Order item options

| Step | Rows |
| --- | ---: |
| Raw options | 193,017 |
| Less: exact duplicates | 2,299 |
| Deduplicated options | 190,718 |
| Less: unmatched or excluded options | 294 |
| Valid matched options | **190,424** |

### Calendar

| Measure | Days |
| --- | ---: |
| Calendar days provided (2023) | 365 |
| Generated calendar days (21 Apr 2020 – 21 Feb 2024) | 1,402 |
| Days with known holiday status | 365 |
| Days with unknown holiday status | 1,037 |
| Holidays marked in the supplied file | 12 |

Sales analysis uses all transaction dates. Holiday comparisons use only days with known holiday information.

## 6. Business Validation

| Measure | Expected baseline |
| --- | ---: |
| Valid order lines | 202,692 |
| Valid orders | 130,587 |
| Identified customers | 20,059 |
| Guest orders | 12,405 |
| Restaurant locations | 27 |
| Observed revenue | $1,771,507.60 |
| Guest revenue | $163,954.01 |
| Identified customer CLV | $1,607,553.59 |
| Recorded option charges (reported separately) | $84,994.54 |
| Orders with paid options | 42,729 |
| Customers inactive for more than 45 days | 17,643 |

Guest revenue plus identified customer CLV equals total recorded revenue.

### Why we use recorded item_price

The supplied field description labels item_price as a unit price. The source values often increase in proportion to quantity. For example, the median price for one Bacon Egg & Cheese is $5.99 and for two it is $11.98.

| Calculation on valid lines | Result |
| --- | ---: |
| SUM(item_price) | $1,771,507.60 |
| SUM(item_price × item_quantity) | $9,920,993.35 |

We use the first value as the working revenue assumption to avoid potentially multiplying quantity twice. This is not a confirmed accounting definition. Option charges are displayed separately because it is unclear whether they are already included. See [data limitations](data_limitations.md).

## 7. Redshift Validation Evidence

Successful Redshift queries shared on 1 January 2027 confirmed 130,587 orders, 20,059 identified customers and $1,771,507.60 observed revenue. Redshift contains 7 core and 19 analytics tables.

| CLV tier | Customers | Total observed CLV |
| --- | ---: | ---: |
| High | 4,012 | $1,231,081.54 |
| Medium | 12,036 | $349,705.53 |
| Low | 4,011 | $26,766.52 |
| Total | 20,059 | $1,607,553.59 |

The successful publication uses 21 February 2024 as the analysis date. Rates and totals are historical, not current-day customer measurements.

### Incremental rerun

The observed Silver rerun reported 202,692 unchanged order lines and zero inserted, updated or deleted order lines. A controlled test of actual source inserts/updates and deletions is still needed. The unchanged rerun alone does not prove that every change scenario works.

## 8. Pipeline Failure and Quality Controls

- **Blocking checks:** unexpected source row-count decrease, conflicting business keys, conflicting attributes within an order, incomplete batch or warehouse reconciliation failure. Investigate before publishing.
- **Quarantine checks:** development records, invalid transaction lines and unmatched or invalid options. Keep excluded data for review.
- **Warnings:** missing customer attributes, zero-price items, bulk records, incomplete holiday information and unavailable discounts.

Future batch counts should be compared with the source snapshot and reconciled, not forced to match these historical totals.

## 9. Reproduce the CSV Profile

With authorized CSV files in a local folder, run:

```powershell
python scripts/profile_sources.py --data-dir "C:\path\to\source-data" --output docs/source_profile.json
```

The profile contains only aggregate statistics, not personal customer or card identifiers. Local profiling is not a replacement for live Glue and Redshift validation.

## 10. Related Documentation

- [Data dictionary](data_dictionary.md)
- [Data limitations and revenue assumptions](data_limitations.md)
- [Source profile](source_profile.json)
- [Validation plan](validation_plan.md)
- [Redshift validation SQL](../sql/redshift_validation.sql)
