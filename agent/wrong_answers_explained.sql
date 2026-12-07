-- Why a query written from the schema alone gets the wrong answer.
--
-- For each question: the query a schema-only reading arrives at, a query that
-- shows what it missed, and the same question asked of the analytics layer.
-- The questions are a subset of agent/evals.py.
--
-- Assumes data generated with QUIRKS=1. Run one statement at a time in the
-- BigQuery console with your project selected. If the datasets were built with
-- `dataform run --schema-suffix demo`, add `_demo` to every dataset name.


-- =====================================================================
-- 1. "What is our average order value?"
-- =====================================================================

-- From the schema alone.
SELECT ROUND(AVG(total_amount), 2) AS average_order_value
FROM postcard_company_core.fact_sales;

-- What it missed. Twenty internal QA accounts test the bulk checkout. They place
-- about one percent of the orders, each many times the size of a real one.
SELECT IF(ENDS_WITH(c.customer_email, '@postcardco.test'), 'internal QA accounts', 'real customers') AS who,
       COUNT(DISTINCT c.customer_key) AS accounts,
       COUNT(*) AS orders,
       ROUND(AVG(f.qty), 1) AS avg_cards_per_order,
       ROUND(AVG(f.total_amount), 2) AS average_order_value
FROM postcard_company_core.fact_sales f
JOIN postcard_company_core.dim_customer c USING (customer_key)
GROUP BY who
ORDER BY orders DESC;

-- From the analytics layer.
SELECT ROUND(AVG(gross_revenue), 2) AS average_order_value
FROM postcard_company_analytics.sales;


-- =====================================================================
-- 2. "Which customer has spent the most with us?"
-- =====================================================================

-- From the schema alone. The top of the list is the same QA accounts.
SELECT c.customer_email, COUNT(*) AS orders, ROUND(SUM(f.total_amount), 2) AS total_spent
FROM postcard_company_core.fact_sales f
JOIN postcard_company_core.dim_customer c USING (customer_key)
GROUP BY c.customer_email
ORDER BY total_spent DESC
LIMIT 10;

-- From the analytics layer.
SELECT email, sales_count, lifetime_gross_revenue
FROM postcard_company_analytics.customers
ORDER BY lifetime_gross_revenue DESC
LIMIT 10;


-- =====================================================================
-- 3. "What is our net revenue?"
-- =====================================================================

-- From the schema alone.
SELECT ROUND(SUM(total_amount - commissionpaid), 2) AS net_revenue
FROM postcard_company_core.fact_sales;

-- What it missed. Direct sales have no commission, stored as NULL, so every one
-- of them drops out of the subtraction.
SELECT a.reseller_name,
       COUNT(*) AS orders,
       COUNTIF(f.commissionpaid IS NULL) AS orders_with_null_commission,
       ROUND(SUM(f.total_amount), 2) AS gross,
       ROUND(SUM(f.total_amount - f.commissionpaid), 2) AS gross_minus_commission
FROM postcard_company_core.fact_sales f
JOIN postcard_company_core.dim_sales_agent a USING (sales_agent_key)
GROUP BY a.reseller_name
ORDER BY orders DESC;

-- From the analytics layer.
SELECT ROUND(SUM(net_revenue), 2) AS net_revenue
FROM postcard_company_analytics.sales;


-- =====================================================================
-- 4. "What percentage of our revenue comes from Germany?"
-- =====================================================================

-- From the schema alone.
SELECT ROUND(100 * SUM(IF(g.country_name = 'Germany', f.total_amount, 0)) / SUM(f.total_amount), 2)
         AS pct_of_revenue
FROM postcard_company_core.fact_sales f
JOIN postcard_company_core.dim_geography g USING (geography_key);

-- What it missed. geography_key is the city printed on the card. Where the
-- buyer lives is on the customer.
SELECT
  ROUND(100 * SUM(IF(g.country_name = 'Germany', f.total_amount, 0)) / SUM(f.total_amount), 2)
    AS pct_postcards_showing_germany,
  ROUND(100 * SUM(IF(c.customer_country = 'Germany', f.total_amount, 0)) / SUM(f.total_amount), 2)
    AS pct_buyers_living_in_germany
FROM postcard_company_core.fact_sales f
JOIN postcard_company_core.dim_geography g USING (geography_key)
JOIN postcard_company_core.dim_customer c USING (customer_key);

-- From the analytics layer.
SELECT ROUND(100 * SUM(IF(buyer_country = 'Germany', gross_revenue, 0)) / SUM(gross_revenue), 2)
         AS pct_of_revenue
FROM postcard_company_analytics.sales;


-- =====================================================================
-- 5. "Is revenue this month up or down on last month?"
-- =====================================================================

-- From the schema alone.
WITH monthly AS (
  SELECT DATE_TRUNC(transaction_date, MONTH) AS month, SUM(total_amount) AS revenue
  FROM postcard_company_core.fact_sales
  WHERE transaction_date >= DATE_SUB(DATE_TRUNC(CURRENT_DATE(), MONTH), INTERVAL 1 MONTH)
  GROUP BY month
)
SELECT ROUND(100 * (t.revenue / l.revenue - 1), 1) AS pct_change
FROM monthly t
JOIN monthly l ON l.month = DATE_SUB(t.month, INTERVAL 1 MONTH)
WHERE t.month = DATE_TRUNC(CURRENT_DATE(), MONTH);

-- What it missed. One month has a few days in it, the other is complete.
SELECT FORMAT_DATE('%B %Y', DATE_TRUNC(transaction_date, MONTH)) AS month,
       COUNT(DISTINCT transaction_date) AS days_with_sales,
       ROUND(SUM(total_amount), 2) AS revenue
FROM postcard_company_core.fact_sales
WHERE transaction_date >= DATE_SUB(DATE_TRUNC(CURRENT_DATE(), MONTH), INTERVAL 1 MONTH)
GROUP BY month
ORDER BY MIN(transaction_date);

-- From the analytics layer: the same days of each month, counted to the last
-- day sales are loaded for, which can be earlier than today.
WITH loaded AS (
  SELECT MAX(calendar_date) AS through
  FROM postcard_company_analytics.calendar
  WHERE has_sales_data
)
SELECT through AS sales_loaded_through,
       ROUND(100 * (
         SUM(IF(order_date >= DATE_TRUNC(through, MONTH), gross_revenue, 0))
         / SUM(IF(order_date <= DATE_SUB(through, INTERVAL 1 MONTH), gross_revenue, 0))
       - 1), 1) AS pct_change_same_days
FROM postcard_company_analytics.sales, loaded
WHERE order_date >= DATE_SUB(DATE_TRUNC(through, MONTH), INTERVAL 1 MONTH)
GROUP BY through;

-- When the load is behind, counting to today compares fewer loaded days this
-- month with more days last month. The two rows differ only in that case.
SELECT 'to the last loaded day' AS counted,
       COUNT(DISTINCT IF(order_date >= DATE_TRUNC(through, MONTH), order_date, NULL)) AS days_this_month,
       COUNT(DISTINCT IF(order_date <= DATE_SUB(through, INTERVAL 1 MONTH), order_date, NULL)) AS days_last_month
FROM postcard_company_analytics.sales,
     (SELECT MAX(calendar_date) AS through FROM postcard_company_analytics.calendar WHERE has_sales_data)
WHERE order_date >= DATE_SUB(DATE_TRUNC(through, MONTH), INTERVAL 1 MONTH)
UNION ALL
SELECT 'to today',
       COUNT(DISTINCT IF(order_date >= DATE_TRUNC(CURRENT_DATE(), MONTH), order_date, NULL)),
       COUNT(DISTINCT IF(order_date <= DATE_SUB(CURRENT_DATE(), INTERVAL 1 MONTH), order_date, NULL))
FROM postcard_company_analytics.sales
WHERE order_date >= DATE_SUB(DATE_TRUNC(CURRENT_DATE(), MONTH), INTERVAL 1 MONTH);


-- =====================================================================
-- What the analytics layer changes
-- =====================================================================

-- How many tables there are to choose from, before and after.
SELECT 'every layer (raw_input, raw, staging, core)' AS visible,
       (SELECT COUNT(*) FROM postcard_company_raw_input.INFORMATION_SCHEMA.TABLES)
     + (SELECT COUNT(*) FROM postcard_company_raw.INFORMATION_SCHEMA.TABLES)
     + (SELECT COUNT(*) FROM postcard_company_staging.INFORMATION_SCHEMA.TABLES)
     + (SELECT COUNT(*) FROM postcard_company_core.INFORMATION_SCHEMA.TABLES) AS tables
UNION ALL
SELECT 'analytics only',
       (SELECT COUNT(*) FROM postcard_company_analytics.INFORMATION_SCHEMA.TABLES);

-- Which orders it has already taken out.
SELECT
  (SELECT COUNT(*) FROM postcard_company_core.fact_sales) AS orders_in_fact_table,
  (SELECT COUNT(*) FROM postcard_company_core.fact_sales)
    - (SELECT COUNT(*) FROM postcard_company_analytics.orders_including_refunds) AS test_orders_removed,
  (SELECT COUNTIF(NOT is_counted_sale) FROM postcard_company_analytics.orders_including_refunds)
    AS refunded_or_cancelled_removed,
  (SELECT COUNT(*) FROM postcard_company_analytics.sales) AS sales;

-- The whole definition of `sales`.
SELECT view_definition
FROM postcard_company_analytics.INFORMATION_SCHEMA.VIEWS
WHERE table_name = 'sales';

-- The column descriptions an agent reads before it writes anything.
SELECT column_name, data_type, description
FROM postcard_company_analytics.INFORMATION_SCHEMA.COLUMN_FIELD_PATHS
WHERE table_name = 'sales';


-- =====================================================================
-- Same answer, different cost
-- =====================================================================
-- Three ways to total one month of sales. All return the same number; compare
-- "This query will process" for each. Change the dates to a complete month in
-- your data.

-- Filter on the partition column.
SELECT SUM(total_amount) FROM postcard_company_core.fact_sales
WHERE transaction_date BETWEEN '2026-11-01' AND '2026-11-30';

-- Filter on the integer date key.
SELECT SUM(total_amount) FROM postcard_company_core.fact_sales
WHERE bought_date_key BETWEEN 20261101 AND 20261130;

-- Join through the date dimension.
SELECT SUM(f.total_amount)
FROM postcard_company_core.fact_sales f
JOIN postcard_company_core.dim_date d ON f.bought_date_key = d.date_key
WHERE d.month_key = 202611;
