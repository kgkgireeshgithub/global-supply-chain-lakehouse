USE GlobalSupplyChainDW;
GO

-- 1. Monthly Revenue and Month-over-Month Growth
CREATE OR ALTER VIEW dbo.vw_monthly_revenue_growth
AS
WITH monthly_revenue AS
(
    SELECT
        YEAR(d.full_date) AS revenue_year,
        MONTH(d.full_date) AS revenue_month,
        DATEFROMPARTS(YEAR(d.full_date), MONTH(d.full_date), 1) AS month_start,
        f.currency_code,
        SUM(f.net_amount) AS monthly_revenue,
        COUNT(DISTINCT f.order_id) AS total_orders
    FROM dbo.fact_sales f
    INNER JOIN dbo.dim_date d
        ON f.date_key = d.date_key
    GROUP BY
        YEAR(d.full_date),
        MONTH(d.full_date),
        f.currency_code
),
revenue_with_previous_month AS
(
    SELECT
        *,
        LAG(monthly_revenue) OVER
        (
            PARTITION BY currency_code
            ORDER BY revenue_year, revenue_month
        ) AS previous_month_revenue
    FROM monthly_revenue
)
SELECT
    revenue_year,
    revenue_month,
    month_start,
    currency_code,
    monthly_revenue,
    previous_month_revenue,
    monthly_revenue - previous_month_revenue AS revenue_change,
    CAST(
        (monthly_revenue - previous_month_revenue) * 100.0
        / NULLIF(previous_month_revenue, 0)
        AS DECIMAL(18,2)
    ) AS revenue_growth_pct,
    total_orders
FROM revenue_with_previous_month;
GO

-- 2. Customer Lifetime Value
CREATE OR ALTER VIEW dbo.vw_customer_lifetime_value
AS
SELECT
    f.customer_id,
    MAX(c.customer_name) AS customer_name,
    f.currency_code,
    COUNT(DISTINCT f.order_id) AS lifetime_orders,
    SUM(f.quantity) AS lifetime_quantity,
    SUM(f.net_amount) AS lifetime_revenue,
    CAST(
        SUM(f.net_amount) / NULLIF(COUNT(DISTINCT f.order_id), 0)
        AS DECIMAL(18,2)
    ) AS average_order_value,
    MIN(d.full_date) AS first_purchase_date,
    MAX(d.full_date) AS latest_purchase_date
FROM dbo.fact_sales f
INNER JOIN dbo.dim_customer c
    ON f.customer_sk = c.customer_sk
INNER JOIN dbo.dim_date d
    ON f.date_key = d.date_key
GROUP BY
    f.customer_id,
    f.currency_code;
GO

-- 3. Product Revenue Ranking
CREATE OR ALTER VIEW dbo.vw_top_products
AS
WITH product_revenue AS
(
    SELECT
        f.product_id,
        p.product_name,
        p.category,
        f.currency_code,
        SUM(f.quantity) AS units_sold,
        COUNT(DISTINCT f.order_id) AS total_orders,
        SUM(f.net_amount) AS total_revenue
    FROM dbo.fact_sales f
    INNER JOIN dbo.dim_product p
        ON f.product_sk = p.product_sk
    GROUP BY
        f.product_id,
        p.product_name,
        p.category,
        f.currency_code
)
SELECT
    product_id,
    product_name,
    category,
    currency_code,
    units_sold,
    total_orders,
    total_revenue,
    DENSE_RANK() OVER
    (
        PARTITION BY currency_code
        ORDER BY total_revenue DESC
    ) AS revenue_rank
FROM product_revenue;
GO

-- 4. Carrier and Monthly Delivery Performance
CREATE OR ALTER VIEW dbo.vw_delivery_performance
AS
SELECT
    YEAR(d.full_date) AS shipment_year,
    MONTH(d.full_date) AS shipment_month,
    f.carrier_name,
    COUNT_BIG(*) AS total_shipments,
    SUM(CASE
        WHEN f.actual_delivery_date IS NOT NULL THEN 1
        ELSE 0
    END) AS delivered_shipments,
    SUM(CASE
        WHEN f.is_delivered_on_time = 1 THEN 1
        ELSE 0
    END) AS on_time_shipments,
    SUM(CASE
        WHEN f.is_delivered_late = 1 THEN 1
        ELSE 0
    END) AS late_shipments,
    CAST(
        SUM(CASE
            WHEN f.is_delivered_on_time = 1 THEN 1.0
            ELSE 0.0
        END) * 100.0
        / NULLIF(
            SUM(CASE
                WHEN f.actual_delivery_date IS NOT NULL THEN 1
                ELSE 0
            END),
            0
        )
        AS DECIMAL(18,2)
    ) AS on_time_delivery_pct,
    CAST(
        AVG(CASE
            WHEN f.actual_delivery_date IS NOT NULL
            THEN CAST(f.delivery_delay_days AS DECIMAL(18,2))
        END)
        AS DECIMAL(18,2)
    ) AS average_delivery_delay_days
FROM dbo.fact_shipments f
INNER JOIN dbo.dim_date d
    ON f.shipment_date_key = d.date_key
GROUP BY
    YEAR(d.full_date),
    MONTH(d.full_date),
    f.carrier_name;
GO

-- 5. Customer Segment Performance
CREATE OR ALTER VIEW dbo.vw_customer_segmentation
AS
SELECT
    c.customer_segment,
    f.currency_code,
    COUNT(DISTINCT f.customer_id) AS total_customers,
    COUNT(DISTINCT f.order_id) AS total_orders,
    SUM(f.net_amount) AS total_revenue,
    CAST(
        SUM(f.net_amount) / NULLIF(COUNT(DISTINCT f.customer_id), 0)
        AS DECIMAL(18,2)
    ) AS revenue_per_customer,
    CAST(
        SUM(f.net_amount) / NULLIF(COUNT(DISTINCT f.order_id), 0)
        AS DECIMAL(18,2)
    ) AS average_order_value
FROM dbo.fact_sales f
INNER JOIN dbo.dim_customer c
    ON f.customer_sk = c.customer_sk
GROUP BY
    c.customer_segment,
    f.currency_code;
GO

-- 6. Order-level Sales and Shipment Performance
CREATE OR ALTER VIEW dbo.vw_sales_shipment_performance
AS
WITH sales_by_order AS
(
    SELECT
        order_id,
        currency_code,
        SUM(net_amount) AS order_revenue,
        COUNT_BIG(*) AS order_items,
        SUM(quantity) AS total_quantity
    FROM dbo.fact_sales
    GROUP BY
        order_id,
        currency_code
),
shipments_by_order AS
(
    SELECT
        order_id,
        COUNT_BIG(*) AS shipment_count,
        SUM(CASE
            WHEN actual_delivery_date IS NOT NULL THEN 1
            ELSE 0
        END) AS delivered_shipments,
        SUM(CASE
            WHEN is_delivered_late = 1 THEN 1
            ELSE 0
        END) AS late_shipments
    FROM dbo.fact_shipments
    GROUP BY order_id
)
SELECT
    s.order_id,
    s.currency_code,
    s.order_revenue,
    s.order_items,
    s.total_quantity,
    COALESCE(sh.shipment_count, 0) AS shipment_count,
    COALESCE(sh.delivered_shipments, 0) AS delivered_shipments,
    COALESCE(sh.late_shipments, 0) AS late_shipments
FROM sales_by_order s
LEFT JOIN shipments_by_order sh
    ON s.order_id = sh.order_id;
GO
