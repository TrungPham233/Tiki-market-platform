-- Like-for-like queries behind docs/insights_and_recommendations.md (PostgreSQL).
-- The crawl list grows over time, so raw shares and totals of two days are not comparable.
-- Run: docker exec -i tiki-postgres psql -U postgres -d tiki_dwh < data_warehouse/sql/insight_queries.sql

-- 1. Brand share on both days, only products kept by the same seller
WITH j AS (
    SELECT b.brand_name, o.price * o.quantity_sold AS rev_old, n.price * n.quantity_sold AS rev_new
    FROM dwh.fact_product_snapshot o
    JOIN dwh.fact_product_snapshot n USING (product_id, seller_id)
    JOIN dwh.dim_brand b ON b.brand_id = n.brand_id
    WHERE o.date_key = 20261215 AND n.date_key = 20261226 AND seller_id <> 'unknown'
)
SELECT brand_name,
       ROUND(SUM(rev_old) * 100 / SUM(SUM(rev_old)) OVER (), 1) AS share_old_pct,
       ROUND(SUM(rev_new) * 100 / SUM(SUM(rev_new)) OVER (), 1) AS share_new_pct
FROM j GROUP BY 1 ORDER BY 3 DESC LIMIT 5;

-- 2. Price index (geometric mean, 2026-12-15 = 100) on a constant panel:
--    products crawled on all 9 December days and sold by the same seller throughout
WITH panel AS (
    SELECT product_id FROM dwh.fact_product_snapshot
    WHERE date_key BETWEEN 20261215 AND 20261226
    GROUP BY 1
    HAVING COUNT(*) = 9 AND COUNT(DISTINCT seller_id) = 1 AND MIN(seller_id) <> 'unknown'
)
SELECT f.date_key, COUNT(*) AS products,
       ROUND(EXP(AVG(LN(f.price / b.price))) * 100, 2) AS price_index,
       SUM(f.quantity_sold) AS units_sold_all_time,
       COUNT(*) FILTER (WHERE f.price < b.price) AS cheaper,
       COUNT(*) FILTER (WHERE f.price > b.price) AS dearer
FROM dwh.fact_product_snapshot f
JOIN panel USING (product_id)
JOIN dwh.fact_product_snapshot b ON b.product_id = f.product_id AND b.date_key = 20261215
WHERE f.date_key BETWEEN 20261215 AND 20261226
GROUP BY 1 ORDER BY 1;
