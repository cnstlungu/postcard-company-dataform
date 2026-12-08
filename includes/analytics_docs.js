/**
 * Column descriptions for the analytics layer.
 *
 * `sales` is `orders_including_refunds` minus the orders that do not count, so
 * the two share their column documentation.
 */

const ORDER_COLUMNS = {
  order_id: "Unique identifier of the order.",
  order_date: "Day the order was placed. The table is partitioned on this column: filter on it to keep queries cheap.",
  fiscal_year: "Financial year the order falls in. The financial year starts on 1 October and is named after the calendar year it ends in, so 1 Oct 2026 to 30 Sep 2027 is fiscal_year 2027.",
  fiscal_quarter: "Quarter of the financial year, 1 to 4. Quarter 1 is October to December.",
  customer_id: "The person who bought. Joins to customers.customer_id. One person keeps one customer_id whether they buy directly or through any reseller.",
  buyer_country: "Country the buyer lives in, as given on this order. Use this for 'where do we sell'. It is unrelated to the place shown on the postcard; for that, join to products.",
  product_key: "The postcard bought. Joins to products.product_key.",
  sales_channel: "How the buyer ordered: 'in-store', 'web' or 'mobile app'. Web and mobile app together are online sales.",
  sales_route: "Who sold it: 'direct' (the company's own shops, site and app) or 'reseller'. This is not the same thing as sales_channel; a reseller sale also has a sales_channel.",
  reseller_name: "Reseller that made the sale. NULL for direct sales.",
  quantity: "Number of postcards in the order.",
  gross_revenue: "What the buyer paid for the order, in euros. Unqualified 'revenue' means this.",
  reseller_commission: "Commission owed to the reseller on this order, in euros. 0 for direct sales, never NULL.",
  net_revenue: "gross_revenue minus reseller_commission, in euros: what the company keeps.",
  unit_price_paid: "Price paid per postcard on this order, in euros. Prices change over time; this is the price at the time of the order, not today's list price.",
};

const ORDERS_INCLUDING_REFUNDS_COLUMNS = Object.assign({}, ORDER_COLUMNS, {
  order_status: "'completed', 'refunded' or 'cancelled'. Only completed orders are sales.",
  is_counted_sale: "TRUE when the order counts as a sale, which is when order_status is 'completed'.",
});

const CUSTOMER_COLUMNS = {
  customer_id: "Identifier of the person. Joins to sales.customer_id.",
  email: "The customer's email address, lower-cased. One email is one customer.",
  first_name: "First name.",
  last_name: "Last name.",
  first_order_date: "Day of the customer's first sale.",
  last_order_date: "Day of the customer's most recent sale.",
  sales_count: "Number of sales to this customer.",
  lifetime_gross_revenue: "Total the customer has paid across all their sales, in euros.",
  lifetime_net_revenue: "lifetime_gross_revenue minus reseller commission, in euros.",
};

const PRODUCT_COLUMNS = {
  product_key: "Unique identifier of the postcard. Joins to sales.product_key.",
  product_name: "Catalogue name, in the form '<format> - <city> - <tagline>'.",
  postcard_format: "Size of the card in inches, for example '4x6' or '5x7'.",
  postcard_city: "City shown on the postcard, by its English name: 'Vienna', 'Munich', 'Moscow'. This is the subject of the card, not where it was sold.",
  postcard_city_local_name: "The same city by its local name where the catalogue has one: 'Wien', 'München', 'Moskva'.",
  postcard_country: "Country of the city shown on the postcard. Not the buyer's country; for that, use sales.buyer_country.",
  postcard_region: "Region of Europe the city shown on the postcard lies in.",
  current_list_price: "Today's list price in euros. Not the price past orders were paid at; for that, use sales.unit_price_paid.",
};

const CALENDAR_COLUMNS = {
  calendar_date: "The day. Joins to sales.order_date.",
  calendar_year: "Calendar year.",
  calendar_quarter: "Calendar quarter, 1 to 4.",
  month_start: "First day of the month the day falls in.",
  month_name: "Month name, for example 'November'.",
  day_name: "Day of the week, for example 'Monday'.",
  fiscal_year: "Financial year. It starts on 1 October and is named after the calendar year it ends in.",
  fiscal_quarter: "Quarter of the financial year, 1 to 4. Quarter 1 is October to December.",
  has_sales_data: "TRUE from the first day sales exist for up to and including the last day they have been loaded for. FALSE for the earlier and later days of those years.",
  is_complete_month: "TRUE when sales for the whole month have been loaded. The current month is FALSE until it ends, and so is the month the data starts in when it starts part-way through; do not compare either with a complete month.",
};

module.exports = {
  ORDER_COLUMNS,
  ORDERS_INCLUDING_REFUNDS_COLUMNS,
  CUSTOMER_COLUMNS,
  PRODUCT_COLUMNS,
  CALENDAR_COLUMNS,
};
