-- SQL Server / GlobalPartners. Read-only checks.
USE GlobalPartners;

SELECT 'order_items' AS table_name, COUNT_BIG(*) AS row_count FROM dbo.order_items
UNION ALL
SELECT 'order_item_options', COUNT_BIG(*) FROM dbo.order_item_options
UNION ALL
SELECT 'date_dim', COUNT_BIG(*) FROM dbo.date_dim;

-- Expected starting counts: 203519, 193017, 365.
SELECT order_id, lineitem_id, COUNT_BIG(*) AS occurrences
FROM dbo.order_items
GROUP BY order_id, lineitem_id
HAVING COUNT_BIG(*) > 1;

SELECT COUNT_BIG(*) AS missing_lineitem_id
FROM dbo.order_items WHERE lineitem_id IS NULL;

SELECT COUNT_BIG(*) AS missing_user_id
FROM dbo.order_items WHERE user_id IS NULL;

SELECT MIN(creation_time_utc) AS first_transaction,
       MAX(creation_time_utc) AS last_transaction
FROM dbo.order_items;
