-- ====================================================================
-- Analytics views, shared by PostgreSQL and the SQLite fallback.
--
-- The loader replaces {dwh} and {analytics} with "dwh." / "analytics." on
-- PostgreSQL and with "dwh_" / "analytics_" on SQLite, so both databases run
-- the same definitions.
--
-- "Current state" views read vw_latest_snapshot (the latest crawl day), the
-- same rule as the Gold aggregates and the Power BI measures. Summing
-- fact_product_snapshot across days would count every product once per day.
-- Average ratings leave out products without reviews (rating_average = 0).
-- ====================================================================

-- 0. Latest crawl day
CREATE VIEW {analytics}vw_latest_snapshot AS
SELECT f.*
FROM {dwh}fact_product_snapshot f
WHERE f.date_key = (SELECT MAX(date_key) FROM {dwh}fact_product_snapshot);

-- 1. Executive Market Overview (KPI cards)
CREATE VIEW {analytics}vw_market_overview AS
SELECT
    MAX(f.date_key) AS snapshot_date_key,
    COUNT(DISTINCT f.product_id) AS total_skus,
    COALESCE(SUM(f.quantity_sold), 0) AS total_units_sold,
    COALESCE(SUM(f.price * f.quantity_sold), 0) AS total_estimated_revenue,
    ROUND(AVG(CASE WHEN f.review_count > 0 THEN f.rating_average END), 2) AS category_avg_rating,
    COUNT(DISTINCT f.brand_id) AS active_brands_count,
    COUNT(DISTINCT f.seller_id) AS active_sellers_count,
    COUNT(CASE WHEN f.is_discount_discrepancy THEN 1 END) AS discount_discrepancy_count
FROM {analytics}vw_latest_snapshot f;

-- 2. BQ2: Brand market share
CREATE VIEW {analytics}vw_brand_market_share AS
WITH brand_totals AS (
    SELECT
        COALESCE(b.brand_name, 'Unknown') AS brand_name,
        COUNT(f.product_id) AS sku_count,
        COALESCE(SUM(f.quantity_sold), 0) AS total_units_sold,
        COALESCE(SUM(f.price * f.quantity_sold), 0) AS estimated_revenue,
        ROUND(AVG(CASE WHEN f.review_count > 0 THEN f.rating_average END), 2) AS avg_rating
    FROM {analytics}vw_latest_snapshot f
    LEFT JOIN {dwh}dim_brand b ON f.brand_id = b.brand_id
    GROUP BY COALESCE(b.brand_name, 'Unknown')
),
market_sum AS (
    SELECT
        SUM(estimated_revenue) AS grand_revenue,
        SUM(total_units_sold) AS grand_volume
    FROM brand_totals
)
SELECT
    bt.brand_name,
    bt.sku_count,
    bt.total_units_sold,
    bt.estimated_revenue,
    bt.avg_rating,
    ROUND(bt.estimated_revenue * 100.0 / NULLIF(m.grand_revenue, 0), 2) AS revenue_share_pct,
    ROUND(bt.total_units_sold * 100.0 / NULLIF(m.grand_volume, 0), 2) AS volume_share_pct
FROM brand_totals bt
CROSS JOIN market_sum m
ORDER BY bt.estimated_revenue DESC;

-- 3. BQ1: Discount brackets (same boundaries as silver_to_gold_aggregations.py)
CREATE VIEW {analytics}vw_discount_saturation AS
SELECT
    CASE
        WHEN f.discount_rate_calc < 10 THEN '0 - 10%'
        WHEN f.discount_rate_calc < 20 THEN '10 - 20%'
        WHEN f.discount_rate_calc < 30 THEN '20 - 30%'
        WHEN f.discount_rate_calc < 50 THEN '30 - 50%'
        ELSE 'Trên 50%'
    END AS discount_bracket,
    COUNT(f.product_id) AS sku_count,
    ROUND(AVG(f.quantity_sold), 1) AS avg_units_sold_per_sku,
    ROUND(AVG(CASE WHEN f.review_count > 0 THEN f.rating_average END), 2) AS avg_rating,
    COALESCE(SUM(f.price * f.quantity_sold), 0) AS bracket_revenue
FROM {analytics}vw_latest_snapshot f
GROUP BY 1
ORDER BY MIN(f.discount_rate_calc);

-- 4. BQ3: Quality risk watchlist (many reviews, low rating)
CREATE VIEW {analytics}vw_quality_risk_watchlist AS
SELECT
    f.product_id,
    p.name AS product_name,
    b.brand_name,
    s.seller_name,
    f.price,
    f.rating_average,
    f.review_count,
    f.quantity_sold
FROM {analytics}vw_latest_snapshot f
JOIN {dwh}dim_product p ON f.product_sk = p.product_sk
LEFT JOIN {dwh}dim_brand b ON f.brand_id = b.brand_id
LEFT JOIN {dwh}dim_seller s ON f.seller_id = s.seller_id
WHERE f.review_count >= 5 AND f.rating_average < 4.5
ORDER BY f.rating_average ASC, f.review_count DESC;

-- 5. BQ4: Assortment matrix (subcategory x price segment)
CREATE VIEW {analytics}vw_assortment_matrix AS
SELECT
    COALESCE(sub.subcategory_name, 'Chưa phân loại') AS subcategory_name,
    f.price_segment,
    COUNT(f.product_id) AS sku_count,
    COALESCE(SUM(f.quantity_sold), 0) AS units_sold,
    ROUND(AVG(f.price), 0) AS avg_segment_price
FROM {analytics}vw_latest_snapshot f
LEFT JOIN {dwh}dim_subcategory sub ON f.subcategory_id = sub.subcategory_id
GROUP BY 1, 2
ORDER BY 1, 2;

-- 6. BQ6: Voice of Customer among negative reviews
CREATE VIEW {analytics}vw_voice_of_customer AS
SELECT
    COUNT(*) AS total_negative_reviews,
    SUM(CASE WHEN is_after_sales_complaint THEN 1 ELSE 0 END) AS after_sales_complaints,
    SUM(CASE WHEN is_defect_complaint THEN 1 ELSE 0 END) AS hardware_defect_complaints,
    ROUND(SUM(CASE WHEN is_after_sales_complaint THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 2) AS after_sales_pct,
    ROUND(SUM(CASE WHEN is_defect_complaint THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 2) AS hardware_defect_pct
FROM {dwh}fact_reviews
WHERE sentiment_label = 'negative';

-- 7. Flash sale and price drop alerts from the stream
CREATE VIEW {analytics}vw_live_price_alerts AS
SELECT
    alert_id,
    alert_type,
    product_name,
    brand_name,
    seller_name,
    old_price,
    new_price,
    price_drop_pct,
    savings_amount,
    triggered_at
FROM {dwh}alerts
ORDER BY triggered_at DESC;

-- 8. Real price changes between consecutive crawl days of a product.
--    Days without a seller are skipped: Tiki still shows a price, but nobody can buy at it.
--    seller_changed = 1: another seller took over the page, so no shop changed its own price.
CREATE VIEW {analytics}vw_price_changes AS
SELECT
    d.product_id,
    p.name AS product_name,
    d.previous_date_key,
    d.date_key,
    d.previous_price,
    d.price,
    ROUND((d.price - d.previous_price) * 100.0 / NULLIF(d.previous_price, 0), 2) AS price_change_pct,
    CASE WHEN d.seller_id <> d.previous_seller_id THEN 1 ELSE 0 END AS seller_changed
FROM (
    SELECT
        f.product_id,
        f.product_sk,
        f.date_key,
        f.price,
        f.seller_id,
        LAG(f.seller_id) OVER (PARTITION BY f.product_id ORDER BY f.date_key) AS previous_seller_id,
        LAG(f.price) OVER (PARTITION BY f.product_id ORDER BY f.date_key) AS previous_price,
        LAG(f.date_key) OVER (PARTITION BY f.product_id ORDER BY f.date_key) AS previous_date_key
    FROM {dwh}fact_product_snapshot f
    WHERE COALESCE(f.seller_id, 'unknown') <> 'unknown'
) d
LEFT JOIN {dwh}dim_product p ON d.product_sk = p.product_sk
WHERE d.previous_price IS NOT NULL AND d.price <> d.previous_price;
