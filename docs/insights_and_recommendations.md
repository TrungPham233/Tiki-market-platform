# 📈 Market Insights & Recommendations

> **Audience:** Category Manager (Thiết bị nhà bếp), Commercial / Marketplace Operations
> **Data:** 2,172 products and 8,175 reviews from Tiki.vn (category 1882). Two crawl days exist (2026-11-16 and 2026-12-15); all "current" numbers use the **latest day only**.
> The crawl was capped at 2,000 listed products per day and covers the lower end of the category (almost all below 1.5M VND).
> All numbers come from the Gold aggregates (`data/lakehouse/serving/agg_*.parquet`).
> "Revenue" = displayed price × `quantity_sold` shown by Tiki, so it is an estimate.

---

## BQ1 – Discount vs sales

| Discount bracket | SKUs | Median units sold | Avg units sold | Avg rating (rated SKUs) |
|:---|---:|---:|---:|---:|
| 0 – 10% | 1,730 | 2 | 35.0 | 4.44 (705) |
| 10 – 20% | 74 | 0 | 6.2 | 4.58 (20) |
| 20 – 30% | 71 | 4 | 294.4 | 4.53 (42) |
| 30 – 50% | 225 | 12 | 462.1 | 4.63 (131) |
| > 50% | 72 | 10 | 241.0 | 4.78 (42) |

- Products discounted 30%+ sell more (median 10–12 vs 2 units). Above 50% both the median and the average are lower than at 30–50%: there is no visible gain from going deeper than 50%.
- Ratings do **not** fall with deeper discounts.
- **Caveat:** this is a cross-section; best-sellers may simply be the ones that get promoted. A causal claim needs price history over time. Two days are available so far, which is not enough.
- **Recommendation:** test a 30–50% cap against >50% on comparable SKUs before setting a policy.

## BQ2 – Brand concentration & 1P share

- **CR5 = 71.1%** of estimated revenue across 291 brands: Lock&Lock 23.7%, Sunhouse 22.9%, Philips 9.6%, Toshiba 9.4%, VinBuy 5.5%.
- **Tiki Trading (1P) = 67.5%** of estimated revenue; 205 other sellers share the rest.
- **Recommendation:** negotiate exclusive launches with the top 3 brands; grow authorized brand stores to reduce dependence on 1P stock.

## BQ3 – Quality watchlist

- **70 SKUs** have ≥ 5 reviews and an average rating below 4.5 (`agg_quality_risk_watchlist`).
- **Recommendation:** review these with vendors and pause paid promotion for the lowest-rated ones.

## BQ4 – Assortment gaps

- **61 of 165** subcategory × price-segment combinations have no product (`agg_assortment_gaps`), counting the three segments below 1.5M VND. The 1.5M–3M segment holds a single SKU because of the crawl cap, so its 54 empty cells say nothing about the market and are left out.
- **Recommendation:** check which empty cells have search demand, then prioritize seller onboarding there.

## BQ6 – Negative reviews (Voice of Customer)

- 731 reviews are 1–2★ (8.9% of all reviews).
- Keyword rules tag **10.7%** of them as after-sales issues (returns, refunds, customer service, slow delivery) and **13.7%** as product defects.
- **Most negative reviews match neither list.** The keyword approach has low coverage, so these shares are a lower bound, not a breakdown.
- **Recommendation:** label a sample of negative reviews and train a proper Vietnamese text classifier before using this for SLA decisions.

## Price changes between the two crawl days

- Of the 1,886 products with a seller on both days (29 days apart), **217** changed selling price: 125 went down, 92 went up, 5 dropped by 30% or more (`analytics.vw_price_changes`).
- Two days are too few for a trend; this becomes useful once the crawl runs daily (roadmap phase 3).
