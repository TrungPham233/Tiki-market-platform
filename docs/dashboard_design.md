# 📊 Power BI Dashboard Architecture & DAX Specification

## 1. Connection & Data Model (Star Schema)

### Data Source
- **Connector:** PostgreSQL database (`localhost:5432`, db: `tiki_dwh`, schema: `dwh` / `analytics`)
- **Alternative (Local file):** SQLite via ODBC / Parquet direct import from `data/lakehouse/gold/`
- **Storage Mode:** Import (recommended for fast DAX calculation and offline demo) or DirectQuery.

### Relationship Diagram
```
  dwh.dim_brand (1)       ──────< (*) dwh.fact_product_snapshot
  dwh.dim_seller (1)      ──────< (*) dwh.fact_product_snapshot
  dwh.dim_subcategory (1) ──────< (*) dwh.fact_product_snapshot
  dwh.dim_date (1)        ──────< (*) dwh.fact_product_snapshot
  dwh.dim_product (1)     ──────< (*) dwh.fact_product_snapshot   (on product_sk)
  dwh.dim_product (1)     ──────< (*) dwh.fact_reviews            (on product_sk)
  dwh.dim_date (1)        ──────< (*) dwh.fact_reviews
```

> [!IMPORTANT]
> Both facts join `dim_product` on `product_sk` (`<product_id>_v<version>`), not `product_id`: a product
> with two SCD2 versions has two rows in `dim_product`. `fact_product_snapshot` holds one row per product
> per crawl day, so every "current" measure below filters to the latest crawl day.
> Verified on 2026-12-15 by querying the model engine of Power BI Desktop after a full refresh: relationships
> ready, measures without errors and equal to the SQL views. Dimension keys in the Excel file are whole numbers,
> with `-1` as the unknown member (a text key would be read as blank and block the refresh).

> [!NOTE]
> `dim_seller` does not link directly to `fact_reviews` in the source data. When slicing reviews by seller, use the DAX `TREATAS` measure provided below to avoid ambiguous snowflake joins.

---

## 2. Seven Core Dashboard Pages

### 📄 Page 1: Executive Market Overview
- **Header:** Category KPI Cards:
  - `[Total Estimated Revenue]`
  - `[Total Quantity Sold]`
  - `[Total Active SKUs]`
  - `[Category Average Rating]`
  - `[CR5 Index %]`
- **Visuals:**
  - Revenue & Units sold by Subcategory (Clustered Bar Chart)
  - Rating distribution across Top 10 Brands (Gauge / Bullet Chart)
  - Live Alert table: price drops of 30% or more between two crawl days from `dwh.alerts`, newest first, with `alert_type` (`SELLER_CHANGE` = another seller took over the page)

### 📄 Page 2: Pricing & Discount Saturation (BQ1)
- **Business Question:** At what discount level does additional discounting stop driving sales?
- **Visuals:**
  - Average Units Sold per SKU by `discount_bracket` (0-10%, 10-20%, 20-30%, 30-50%, >50%) (Column Chart)
  - Scatter Plot: `discount_rate_calc` (X-axis) vs `quantity_sold` (Y-axis), bubble size = `revenue`
  - Slicer: Price Segments (`Dưới 200k`, `200k - 500k`, `500k - 1.5M`, `1.5M - 3M`, `Trên 3M`). It filters the scatter plot only; the two column charts read `agg_discount_saturation`, which has no price segment

### 📄 Page 3: Brand & Seller Market Share (BQ2)
- **Business Question:** Who controls the category? Is the market overly concentrated?
- **Visuals:**
  - Market Share by Estimated Revenue (Treemap)
  - Top 5 Brands Concentration Ratio (CR5 KPI Card; 80.7% on 2026-12-26)
  - Seller Breakdown: Tiki Trading (1P) vs all other sellers (Donut Chart, `dim_seller[seller_group]`). `is_official_seller` is not used: it is false for every seller in the crawled data
  - Brand ranking table, sorted by estimated revenue

### 📄 Page 4: Customer Perception & Quality Risk Watchlist (BQ3)
- **Business Question:** Which products pose severe reputational risks?
- **Visuals:**
  - Scatter Matrix: Review Count (X-axis) vs Rating Average (Y-axis)
  - Table: **Quality Risk Watchlist** (Filtered where `review_count >= 5` AND `rating_average < 4.5`)
    - Columns: Product ID, Brand, Current Price, Rating, Reviews, Units Sold, Name; lowest rating first; filter measure `[Is Quality Risk]`

### 📄 Page 5: Assortment & Merchandising Gap Analysis (BQ4)
- **Business Question:** Which subcategories lack mainstream price offerings?
- **Visuals:**
  - Heatmap Matrix: Rows = `subcategory_name`, Columns = `price_segment`, Values = `Count of SKUs`
  - Gap Action Plan table: subcategory × segment cells below 1.5M VND with no product (`[Is Assortment Gap]`), subcategories with the highest revenue first

### 📄 Page 6: Marketing Priority Matrix
- **Business Question:** Where should promotional and marketing budgets be allocated?
- **Visuals:**
  - 4-Quadrant Bubble Chart:
    - **Quadrant I (Stars):** High Sales Volume + High Rating $\to$ Prioritize for Homepage Banners & Mega Sale Campaigns.
    - **Quadrant II (Opportunities):** Low Volume + High Rating $\to$ Boost ad spend / SEO indexing.
    - **Quadrant III (Risks):** High Volume + Low Rating $\to$ Urgent supplier audit / return policy check.
    - **Quadrant IV (Low Priority):** Low Volume + Low Rating $\to$ Phase out / delist.
  - Thresholds: high volume = 100 units or more, high rating = 4.5 or more, both only for products with 5 reviews or more (others are shown as "Chưa đủ đánh giá"). The 100-unit limit is a working assumption, not a business rule.
  - Stars table (`[Is Star]`) and full strategy table (`[Strategy]`)

### 📄 Page 7: Voice of Customer (VoC) Complaint Root-Causes (BQ6)
- **Business Question:** What drives customer negative reviews (1-2 stars)?
- **Visuals:**
  - Breakdown: **After-sales / CSKH complaints** vs **Hardware technical defects** (Donut Chart)
  - Insight Callout: share of negative reviews tagged by each keyword list (2026-12-26: 10.4% after-sales, 13.8% product defects). Most negative reviews match neither list, so show the untagged share as well and do not present this as a full breakdown.
  - Word cloud / Top n-grams frequency table

---

> **Table rule:** do not put a raw `fact_product_snapshot` column next to columns of two or more dimensions. Power BI then evaluates the measures for every combination and the table never loads; use a measure such as `[Current Price]`. Covered by `tests/test_dashboard_pbip.py`.

## 3. Production DAX Formula Catalog

```dax
// 1. Total Estimated Revenue (latest crawl day in the current filter context)
Total Estimated Revenue = 
VAR LatestDay = MAX(fact_product_snapshot[date_key])
RETURN
    CALCULATE(
        SUMX(fact_product_snapshot, fact_product_snapshot[price] * fact_product_snapshot[quantity_sold]),
        fact_product_snapshot[date_key] = LatestDay
    )

// 2. Total Volume Sold
Total Volume Sold = 
VAR LatestDay = MAX(fact_product_snapshot[date_key])
RETURN
    CALCULATE(
        SUM(fact_product_snapshot[quantity_sold]),
        fact_product_snapshot[date_key] = LatestDay
    )

// 3. Category Average Rating (products without reviews are excluded)
Average Rating = 
VAR LatestDay = MAX(fact_product_snapshot[date_key])
RETURN
    CALCULATE(
        AVERAGEX(
            FILTER(fact_product_snapshot, fact_product_snapshot[review_count] > 0),
            fact_product_snapshot[rating_average]
        ),
        fact_product_snapshot[date_key] = LatestDay
    )

// Total Active SKUs, Average Discount Rate % and Average Review Count use the same LatestDay pattern.

// 4. CR5 Concentration Ratio (Top 5 Brands Revenue Share %)
CR5 Index % = 
VAR Top5Revenue = 
    CALCULATE(
        [Total Estimated Revenue],
        TOPN(5, ALL(dim_brand[brand_name]), [Total Estimated Revenue], DESC)
    )
VAR TotalRevenueAll = 
    CALCULATE([Total Estimated Revenue], ALL(dim_brand))
RETURN
    DIVIDE(Top5Revenue, TotalRevenueAll, 0)

// 5. Positive Sentiment Ratio %
Positive Review Ratio % = 
VAR PositiveCount = 
    CALCULATE(COUNTROWS(fact_reviews), fact_reviews[sentiment_label] = "positive")
VAR TotalReviews = 
    COUNTROWS(fact_reviews)
RETURN
    DIVIDE(PositiveCount, TotalReviews, 0)

// 6. After-Sales Complaint Rate in Negative Reviews %
AfterSales Complaint % = 
VAR AfterSalesCount = 
    CALCULATE(
        COUNTROWS(fact_reviews),
        fact_reviews[is_after_sales_complaint] = TRUE(),
        fact_reviews[sentiment_label] = "negative"
    )
VAR TotalNegative = 
    CALCULATE(COUNTROWS(fact_reviews), fact_reviews[sentiment_label] = "negative")
RETURN
    DIVIDE(AfterSalesCount, TotalNegative, 0)

// 7. Fact-to-Fact Virtual Join via TREATAS (Seller -> Reviews)
Reviews By Seller = 
CALCULATE(
    COUNTROWS(fact_reviews),
    TREATAS(
        VALUES(fact_product_snapshot[product_sk]),
        fact_reviews[product_sk]
    )
)
```

