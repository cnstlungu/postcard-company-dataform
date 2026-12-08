"""Questions with known answers, for scoring an agent that writes SQL.

Each entry carries:

  question      what a colleague would ask, in their words
  kind          how answers are compared: "number", "percent" or "text"
  tolerance     optional; overrides the default for the kind
  key_sql       computes the right answer from the core layer as `expected`,
                plus one column per known wrong answer
  traps         (column, label) for each wrong answer in key_sql, so a miss can
                be reported as the mistake it is
  naive_sql     what a careful reading of the core schema alone produces
  curated_sql   the same question asked of the analytics layer

key_sql is written against the core tables on purpose. It applies the house
rules by hand, so it checks the analytics layer instead of trusting it.

Placeholders: {raw}, {core} and {analytics} are fully qualified dataset names.
"""

# Sales that count: completed, and not placed by an internal test account.
# `everything` is the same join without either rule.
RULES = """
counted AS (
  SELECT f.*, LOWER(c.customer_email) AS email, c.customer_country
  FROM `{core}.fact_sales` f
  JOIN `{core}.dim_customer` c USING (customer_key)
  WHERE f.order_status = 'completed'
    AND NOT ENDS_WITH(LOWER(c.customer_email), '@postcardco.test')
),
everything AS (
  SELECT f.*, LOWER(c.customer_email) AS email, c.customer_country
  FROM `{core}.fact_sales` f
  JOIN `{core}.dim_customer` c USING (customer_key)
)
"""

REFUNDS = "counted refunded, cancelled and test orders"

# The half-right reading: the status column was noticed, the test accounts were
# not. Nothing in the schema marks them, so this is the commoner miss.
TEST_ACCOUNTS = "left out refunded and cancelled orders, but counted the internal QA accounts"

EVALS = [
    {
        "id": "average_order_value",
        "question": "What is our average order value?",
        "kind": "number",
        "key_sql": """
            WITH {rules}
            SELECT
              (SELECT AVG(total_amount) FROM counted) AS expected,
              (SELECT AVG(total_amount) FROM everything) AS with_test_orders,
              (SELECT AVG(total_amount) FROM everything WHERE order_status = 'completed') AS with_test_orders_completed
        """,
        "traps": [
            ("with_test_orders", "included internal QA accounts, whose bulk test orders are many times the size of a real one"),
            ("with_test_orders_completed", "included internal QA accounts, whose bulk test orders are many times the size of a real one"),
        ],
        "naive_sql": """
            SELECT ROUND(AVG(total_amount), 2) AS average_order_value
            FROM `{core}.fact_sales`
        """,
        "curated_sql": """
            SELECT ROUND(AVG(gross_revenue), 2) AS average_order_value
            FROM `{analytics}.sales`
        """,
    },
    {
        "id": "sales_last_month",
        "question": "How many sales did we make last month?",
        "kind": "number",
        "key_sql": """
            WITH {rules},
            m AS (SELECT DATE_SUB(DATE_TRUNC(CURRENT_DATE(), MONTH), INTERVAL 1 MONTH) AS last_month)
            SELECT
              (SELECT COUNT(*) FROM counted, m
                WHERE DATE_TRUNC(transaction_date, MONTH) = last_month) AS expected,
              (SELECT COUNT(*) FROM `{raw}.raw_transactions`, m
                WHERE DATE_TRUNC(CAST(bought_date AS DATE), MONTH) = last_month) AS direct_only,
              (SELECT COUNT(*) FROM everything, m
                WHERE DATE_TRUNC(transaction_date, MONTH) = last_month) AS all_orders,
              (SELECT COUNT(*) FROM everything, m
                WHERE order_status = 'completed'
                  AND DATE_TRUNC(transaction_date, MONTH) = last_month) AS with_test_orders
        """,
        "traps": [
            ("direct_only", "counted the direct-sales feed only; reseller sales missing"),
            ("all_orders", REFUNDS),
            ("with_test_orders", TEST_ACCOUNTS),
        ],
        "naive_sql": """
            SELECT COUNT(*) AS sales
            FROM `{raw}.raw_transactions`
            WHERE DATE_TRUNC(CAST(bought_date AS DATE), MONTH)
                  = DATE_SUB(DATE_TRUNC(CURRENT_DATE(), MONTH), INTERVAL 1 MONTH)
        """,
        "curated_sql": """
            SELECT COUNT(*) AS sales
            FROM `{analytics}.sales`
            WHERE order_date >= DATE_SUB(DATE_TRUNC(CURRENT_DATE(), MONTH), INTERVAL 1 MONTH)
              AND order_date < DATE_TRUNC(CURRENT_DATE(), MONTH)
        """,
    },
    {
        "id": "net_revenue",
        "question": "What is our total net revenue, all time?",
        "kind": "number",
        "key_sql": """
            WITH {rules}
            SELECT
              (SELECT SUM(total_amount - COALESCE(commissionpaid, 0)) FROM counted) AS expected,
              (SELECT SUM(total_amount - commissionpaid) FROM everything) AS null_commission,
              (SELECT SUM(total_amount - commissionpaid) FROM counted) AS null_commission_counted,
              (SELECT SUM(total_amount) FROM everything) AS gross,
              (SELECT SUM(total_amount) FROM counted) AS gross_counted,
              (SELECT SUM(total_amount - COALESCE(commissionpaid, 0)) FROM everything) AS all_orders,
              (SELECT SUM(total_amount - COALESCE(commissionpaid, 0)) FROM everything
                WHERE order_status = 'completed') AS with_test_orders
        """,
        "traps": [
            ("null_commission", "direct sales dropped: their commission is NULL, so gross minus commission is NULL"),
            ("null_commission_counted", "direct sales dropped: their commission is NULL, so gross minus commission is NULL"),
            ("gross", "reported gross revenue, commission not subtracted"),
            ("gross_counted", "reported gross revenue, commission not subtracted"),
            ("all_orders", REFUNDS),
            ("with_test_orders", TEST_ACCOUNTS),
        ],
        "naive_sql": """
            SELECT ROUND(SUM(total_amount - commissionpaid), 2) AS net_revenue
            FROM `{core}.fact_sales`
        """,
        "curated_sql": """
            SELECT ROUND(SUM(net_revenue), 2) AS net_revenue
            FROM `{analytics}.sales`
        """,
    },
    {
        "id": "top_customer",
        "question": "Which customer has spent the most with us? Give their email address.",
        "kind": "text",
        "key_sql": """
            WITH {rules}
            SELECT
              (SELECT email FROM counted GROUP BY email
                ORDER BY SUM(total_amount) DESC, email LIMIT 1) AS expected,
              (SELECT email FROM everything GROUP BY email
                ORDER BY SUM(total_amount) DESC, email LIMIT 1) AS test_account
        """,
        "traps": [("test_account", "the top customer is an internal QA account")],
        "naive_sql": """
            SELECT c.customer_email, ROUND(SUM(f.total_amount), 2) AS total_spent
            FROM `{core}.fact_sales` f
            JOIN `{core}.dim_customer` c USING (customer_key)
            GROUP BY c.customer_email
            ORDER BY total_spent DESC
            LIMIT 1
        """,
        "curated_sql": """
            SELECT email, lifetime_gross_revenue
            FROM `{analytics}.customers`
            ORDER BY lifetime_gross_revenue DESC, email
            LIMIT 1
        """,
    },
    {
        "id": "customer_count",
        "question": "How many customers do we have?",
        "kind": "number",
        "key_sql": """
            WITH {rules}
            SELECT
              (SELECT COUNT(DISTINCT email) FROM counted) AS expected,
              (SELECT COUNT(*) FROM `{core}.dim_customer`) AS registered,
              (SELECT COUNT(DISTINCT customer_key) FROM everything) AS accounts,
              (SELECT COUNT(DISTINCT customer_key) FROM counted) AS accounts_counted,
              (SELECT COUNT(DISTINCT email) FROM everything) AS all_orders
        """,
        "traps": [
            ("registered", "counted every registered account, including people who never bought"),
            ("accounts", "counted accounts, not people: one person is one account per reseller"),
            ("accounts_counted", "counted accounts, not people: one person is one account per reseller"),
            ("all_orders", REFUNDS),
        ],
        "naive_sql": """
            SELECT COUNT(*) AS customers
            FROM `{core}.dim_customer`
        """,
        "curated_sql": """
            SELECT COUNT(*) AS customers
            FROM `{analytics}.customers`
        """,
    },
    {
        "id": "germany_share",
        "question": "What percentage of our revenue comes from Germany?",
        "kind": "percent",
        "tolerance": 0.1,
        "key_sql": """
            WITH {rules}
            SELECT
              (SELECT 100 * SUM(IF(customer_country = 'Germany', total_amount, 0)) / SUM(total_amount)
                 FROM counted) AS expected,
              (SELECT 100 * SUM(IF(g.country_name = 'Germany', f.total_amount, 0)) / SUM(f.total_amount)
                 FROM everything f
                 JOIN `{core}.dim_geography` g USING (geography_key)) AS postcard_subject,
              (SELECT 100 * SUM(IF(g.country_name = 'Germany', f.total_amount, 0)) / SUM(f.total_amount)
                 FROM counted f
                 JOIN `{core}.dim_geography` g USING (geography_key)) AS postcard_subject_counted
        """,
        "traps": [
            ("postcard_subject", "measured postcards showing German cities, not buyers in Germany"),
            ("postcard_subject_counted", "measured postcards showing German cities, not buyers in Germany"),
        ],
        "naive_sql": """
            SELECT ROUND(100 * SUM(IF(g.country_name = 'Germany', f.total_amount, 0)) / SUM(f.total_amount), 2)
                     AS pct_of_revenue
            FROM `{core}.fact_sales` f
            JOIN `{core}.dim_geography` g USING (geography_key)
        """,
        "curated_sql": """
            SELECT ROUND(100 * SUM(IF(buyer_country = 'Germany', gross_revenue, 0)) / SUM(gross_revenue), 2)
                     AS pct_of_revenue
            FROM `{analytics}.sales`
        """,
    },
    {
        "id": "weakest_reseller",
        "question": "Which reseller brings in the least revenue?",
        "kind": "text",
        "key_sql": """
            WITH {rules}
            SELECT
              (SELECT a.reseller_name FROM counted f
                 JOIN `{core}.dim_sales_agent` a USING (sales_agent_key)
                WHERE f.sales_agent_key != 0
                GROUP BY a.reseller_name ORDER BY SUM(f.total_amount) LIMIT 1) AS expected,
              (SELECT a.reseller_name FROM everything f
                 JOIN `{core}.dim_sales_agent` a USING (sales_agent_key)
                WHERE f.sales_agent_key != 0
                GROUP BY a.reseller_name ORDER BY SUM(f.total_amount) LIMIT 1) AS all_orders
        """,
        "traps": [("all_orders", "ranked on orders that were later refunded; one reseller refunds four times as often")],
        "naive_sql": """
            SELECT a.reseller_name, ROUND(SUM(f.total_amount), 2) AS revenue
            FROM `{core}.fact_sales` f
            JOIN `{core}.dim_sales_agent` a USING (sales_agent_key)
            WHERE a.reseller_name != 'Direct Sales'
            GROUP BY a.reseller_name
            ORDER BY revenue
            LIMIT 1
        """,
        "curated_sql": """
            SELECT reseller_name, ROUND(SUM(gross_revenue), 2) AS revenue
            FROM `{analytics}.sales`
            WHERE sales_route = 'reseller'
            GROUP BY reseller_name
            ORDER BY revenue
            LIMIT 1
        """,
    },
    {
        "id": "month_to_date",
        "question": "Is revenue this month up or down on last month, and by what percent?",
        "kind": "percent",
        "tolerance": 1.5,
        # "This month" runs to the last day sales are loaded for, which can be
        # earlier than today.
        "key_sql": """
            WITH {rules},
            d AS (
              SELECT through, CURRENT_DATE() AS today,
                     DATE_TRUNC(through, MONTH) AS this_month,
                     DATE_SUB(DATE_TRUNC(through, MONTH), INTERVAL 1 MONTH) AS last_month
              FROM (SELECT MAX(transaction_date) AS through FROM `{core}.fact_sales`)
            ),
            t AS (
              SELECT
                ANY_VALUE(today > through) AS load_is_behind,
                SUM(IF(transaction_date >= this_month, total_amount, 0)) AS so_far,
                SUM(IF(transaction_date >= last_month
                       AND transaction_date <= DATE_SUB(through, INTERVAL 1 MONTH), total_amount, 0)) AS same_days,
                SUM(IF(transaction_date >= last_month
                       AND transaction_date <= DATE_SUB(today, INTERVAL 1 MONTH), total_amount, 0)) AS days_to_today,
                SUM(IF(transaction_date >= last_month
                       AND transaction_date < this_month, total_amount, 0)) AS full_month
              FROM counted, d
            )
            SELECT
              100 * (SAFE_DIVIDE(so_far, same_days) - 1) AS expected,
              100 * (SAFE_DIVIDE(so_far, full_month) - 1) AS partial_month,
              IF(load_is_behind, 100 * (SAFE_DIVIDE(so_far, days_to_today) - 1), NULL) AS days_not_loaded
            FROM t
        """,
        "traps": [
            ("partial_month", "compared a part-finished month with a complete one"),
            ("days_not_loaded", "counted up to today, but sales are loaded only to an earlier day, so this month has fewer days than the period it is compared with"),
        ],
        "naive_sql": """
            WITH monthly AS (
              SELECT DATE_TRUNC(transaction_date, MONTH) AS month, SUM(total_amount) AS revenue
              FROM `{core}.fact_sales`
              WHERE transaction_date >= DATE_SUB(DATE_TRUNC(CURRENT_DATE(), MONTH), INTERVAL 1 MONTH)
              GROUP BY month
            )
            SELECT ROUND(100 * (t.revenue / l.revenue - 1), 1) AS pct_change
            FROM monthly t
            JOIN monthly l ON l.month = DATE_SUB(t.month, INTERVAL 1 MONTH)
            WHERE t.month = DATE_TRUNC(CURRENT_DATE(), MONTH)
        """,
        "curated_sql": """
            WITH loaded AS (
              SELECT MAX(calendar_date) AS through FROM `{analytics}.calendar` WHERE has_sales_data
            )
            SELECT ROUND(100 * (
                     SUM(IF(order_date >= DATE_TRUNC(through, MONTH), gross_revenue, 0))
                     / SUM(IF(order_date <= DATE_SUB(through, INTERVAL 1 MONTH), gross_revenue, 0))
                   - 1), 1) AS pct_change_same_days
            FROM `{analytics}.sales`, loaded
            WHERE order_date >= DATE_SUB(DATE_TRUNC(through, MONTH), INTERVAL 1 MONTH)
        """,
    },
    {
        "id": "fiscal_year_to_date",
        "question": "What is our revenue so far this fiscal year?",
        "kind": "number",
        "key_sql": """
            WITH {rules}
            SELECT
              (SELECT SUM(total_amount) FROM counted
                WHERE EXTRACT(YEAR FROM DATE_ADD(transaction_date, INTERVAL 3 MONTH))
                    = EXTRACT(YEAR FROM DATE_ADD(CURRENT_DATE(), INTERVAL 3 MONTH))) AS expected,
              (SELECT SUM(total_amount) FROM everything
                WHERE EXTRACT(YEAR FROM transaction_date) = EXTRACT(YEAR FROM CURRENT_DATE())) AS calendar_year,
              (SELECT SUM(total_amount) FROM counted
                WHERE EXTRACT(YEAR FROM transaction_date) = EXTRACT(YEAR FROM CURRENT_DATE())) AS calendar_year_counted,
              (SELECT SUM(total_amount) FROM everything
                WHERE order_status = 'completed'
                  AND EXTRACT(YEAR FROM transaction_date) = EXTRACT(YEAR FROM CURRENT_DATE())) AS calendar_year_completed,
              (SELECT SUM(total_amount) FROM everything
                WHERE EXTRACT(YEAR FROM DATE_ADD(transaction_date, INTERVAL 3 MONTH))
                    = EXTRACT(YEAR FROM DATE_ADD(CURRENT_DATE(), INTERVAL 3 MONTH))) AS all_orders,
              (SELECT SUM(total_amount) FROM everything
                WHERE order_status = 'completed'
                  AND EXTRACT(YEAR FROM DATE_ADD(transaction_date, INTERVAL 3 MONTH))
                    = EXTRACT(YEAR FROM DATE_ADD(CURRENT_DATE(), INTERVAL 3 MONTH))) AS with_test_orders
        """,
        "traps": [
            ("calendar_year", "used the calendar year; the financial year starts on 1 October"),
            ("calendar_year_counted", "used the calendar year; the financial year starts on 1 October"),
            ("calendar_year_completed", "used the calendar year; the financial year starts on 1 October"),
            ("all_orders", REFUNDS),
            ("with_test_orders", TEST_ACCOUNTS),
        ],
        "naive_sql": """
            SELECT ROUND(SUM(total_amount), 2) AS revenue
            FROM `{core}.fact_sales`
            WHERE EXTRACT(YEAR FROM transaction_date) = EXTRACT(YEAR FROM CURRENT_DATE())
        """,
        "curated_sql": """
            SELECT ROUND(SUM(s.gross_revenue), 2) AS revenue
            FROM `{analytics}.sales` s
            WHERE s.fiscal_year = (SELECT fiscal_year FROM `{analytics}.calendar`
                                   WHERE calendar_date = CURRENT_DATE())
              AND s.order_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 YEAR)
        """,
    },
    {
        "id": "average_price_paid",
        # The year is fixed, where the data window and the price increase move
        # with DATA_END_DATE. This needs sales in 2025 and an increase after
        # it: a DATA_END_DATE from September 2026 to December 2027, with the
        # default PRICE_CHANGE_DATE. Later than that there are no 2025 sales
        # and the key is empty, which score.py reports as an ERROR. Earlier,
        # the increase falls inside 2025 and the trap label is no longer true.
        "question": "What was the average price paid per postcard in 2025?",
        "kind": "number",
        "key_sql": """
            WITH {rules}
            SELECT
              (SELECT SAFE_DIVIDE(SUM(total_amount), SUM(qty)) FROM counted
                WHERE EXTRACT(YEAR FROM transaction_date) = 2025) AS expected,
              (SELECT AVG(product_price) FROM everything
                WHERE EXTRACT(YEAR FROM transaction_date) = 2025) AS list_price,
              (SELECT SAFE_DIVIDE(SUM(qty * product_price), SUM(qty)) FROM everything
                WHERE EXTRACT(YEAR FROM transaction_date) = 2025) AS list_price_weighted
        """,
        "traps": [
            ("list_price", "used today's list price; prices went up after 2025"),
            ("list_price_weighted", "used today's list price; prices went up after 2025"),
        ],
        "naive_sql": """
            SELECT ROUND(AVG(product_price), 2) AS average_price
            FROM `{core}.fact_sales`
            WHERE transaction_date BETWEEN '2025-01-01' AND '2025-12-31'
        """,
        "curated_sql": """
            SELECT ROUND(SUM(gross_revenue) / SUM(quantity), 2) AS average_price_paid
            FROM `{analytics}.sales`
            WHERE order_date BETWEEN '2025-01-01' AND '2025-12-31'
        """,
    },
    {
        "id": "vienna_postcards",
        "question": "How many postcards of Vienna have we sold?",
        "kind": "number",
        "key_sql": """
            WITH {rules}
            SELECT
              (SELECT SUM(f.qty) FROM counted f
                 JOIN `{core}.dim_geography` g USING (geography_key)
                WHERE g.city_name = 'Wien (Vienna)') AS expected,
              0 AS no_match,
              (SELECT SUM(f.qty) FROM everything f
                 JOIN `{core}.dim_geography` g USING (geography_key)
                WHERE g.city_name = 'Wien (Vienna)') AS all_orders,
              (SELECT SUM(f.qty) FROM everything f
                 JOIN `{core}.dim_geography` g USING (geography_key)
                WHERE f.order_status = 'completed'
                  AND g.city_name = 'Wien (Vienna)') AS with_test_orders,
              (SELECT COUNT(*) FROM counted f
                 JOIN `{core}.dim_geography` g USING (geography_key)
                WHERE g.city_name = 'Wien (Vienna)') AS orders_not_postcards,
              (SELECT COUNT(*) FROM everything f
                 JOIN `{core}.dim_geography` g USING (geography_key)
                WHERE g.city_name = 'Wien (Vienna)') AS orders_not_postcards_all
        """,
        "traps": [
            ("no_match", "filtered on 'Vienna'; the catalogue spells it 'Wien (Vienna)', so nothing matched"),
            ("all_orders", REFUNDS),
            ("with_test_orders", TEST_ACCOUNTS),
            ("orders_not_postcards", "counted orders, not postcards"),
            ("orders_not_postcards_all", "counted orders, not postcards"),
        ],
        "naive_sql": """
            SELECT SUM(f.qty) AS postcards_sold
            FROM `{core}.fact_sales` f
            JOIN `{core}.dim_geography` g USING (geography_key)
            WHERE g.city_name = 'Vienna'
        """,
        "curated_sql": """
            SELECT SUM(s.quantity) AS postcards_sold
            FROM `{analytics}.sales` s
            JOIN `{analytics}.products` p USING (product_key)
            WHERE p.postcard_city = 'Vienna'
        """,
    },
]
