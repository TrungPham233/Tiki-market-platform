# 📈 Market Insights & Recommendations

> **Audience:** Category Manager (Thiết bị nhà bếp), Commercial / Marketplace Operations
> **Data:** 2,321 products and 9,614 reviews from Tiki.vn (category 1882), ten crawl days from 2026-11-16 to 2026-12-26. "Current" numbers use the **latest day only** (2026-12-26).
> The crawl was capped at 2,000 listed products per day and covers the lower end of the category (5 products cost more than 1.5M VND).
> Current numbers come from the Gold aggregates and the DWH views; comparisons over time from `data_warehouse/sql/insight_queries.sql`.
> "Revenue" = displayed price × all-time `quantity_sold` shown by Tiki. It is an estimate of sales to date, not of sales in the period.

---

## Read this first: raw shares of two days are not comparable

Between 2026-12-15 and 2026-12-26 estimated revenue rose from 82.5 to 122.4 billion VND and Lock&Lock's share from 23.7% to 35.3%. **That is not market growth.** 149 products entered the crawl list with units sold over their whole life, worth 44.6 billion; one Lock&Lock kettle alone brought 12.4 billion. On the 1,926 products kept by the same seller, shares hardly moved:

| | 2026-12-15 | 2026-12-26 |
|:---|---:|---:|
| Lock&Lock | 26.9% | 27.0% |
| Sunhouse | 20.3% | 20.8% |
| Toshiba | 10.7% | 10.3% |
| Philips | 9.6% | 9.3% |
| VinBuy | 6.3% | 6.8% |
| Top 5 brands | 73.9% | 74.3% |
| Tiki Trading (seller) | 69.9% | 69.2% |

So the current shares below depend on which products the capped crawl happens to include.

## BQ1 – Discount vs sales

| Discount bracket | SKUs | Median units sold | Avg units sold | Avg rating (rated SKUs) |
|:---|---:|---:|---:|---:|
| 0 – 10% | 1,793 | 1 | 27.5 | 4.45 (704) |
| 10 – 20% | 88 | 0 | 3.6 | 4.48 (28) |
| 20 – 30% | 86 | 2 | 401.3 | 4.48 (54) |
| 30 – 50% | 328 | 14 | 442.0 | 4.65 (206) |
| > 50% | 26 | 0 | 9.8 | 4.74 (17) |

- Products discounted 30–50% have sold the most (median 14 units against 1 at 0–10%). Without the 208 products that have no seller (Tiki shows 0 units for them) the medians are 18 and 2: same picture.
- **Above 50% no conclusion is possible:** the bracket fell from 72 to 26 SKUs, only 15 of them with a seller; 47 products moved down to 30–50%.
- Ratings do not fall with deeper discounts.
- **Caveat:** units sold are all-time while the discount is today's, so this shows which products are on discount, not what a discount does to sales.
- **Recommendation:** use 30–50% as the reference range and test it on comparable SKUs before setting a policy.

## BQ2 – Brand concentration & 1P share

- **CR5 = 80.7%** of estimated revenue across 295 brands: Lock&Lock 35.3%, Toshiba 16.4%, Sunhouse 12.8%, Philips 12.0%, VinBuy 4.2%.
- **Tiki Trading (1P) = 80.1%** of estimated revenue; 202 other sellers share the rest.
- On a constant set of products the figures are 74% and 69% (table above). Either way a few brands and one seller dominate.
- **Recommendation:** negotiate exclusive launches with the top 4 brands; grow authorized brand stores to reduce dependence on 1P stock.

## BQ3 – Quality watchlist

- **84 SKUs** have ≥ 5 reviews and an average rating below 4.5 (`agg_quality_risk_watchlist`).
- **Recommendation:** review these with vendors and pause paid promotion for the lowest-rated ones.

## BQ4 – Assortment gaps

- **69 of 177** subcategory × price-segment combinations have no product: 59 known subcategories × the three segments below 1.5M VND. The 1.5M–3M segment is left out because the crawl cap leaves only 5 SKUs in it, and products without a known subcategory are not counted.
- **Recommendation:** check which empty cells have search demand, then prioritize seller onboarding there.

## BQ6 – Negative reviews (Voice of Customer)

- 776 reviews are 1–2★ (8.1% of all reviews).
- Keyword rules tag **10.4%** of them as after-sales issues (returns, refunds, customer service, slow delivery) and **13.8%** as product defects.
- **Most negative reviews match neither list.** The keyword approach has low coverage, so these shares are a lower bound, not a breakdown.
- **Recommendation:** label a sample of negative reviews and train a proper Vietnamese text classifier before using this for SLA decisions.

## Prices from 2026-12-15 to 2026-12-26

- **Prices were almost flat.** On a constant panel (1,913 products crawled on all nine December days, same seller throughout) the price index ended at **100.6** (2026-12-15 = 100), after a peak of 100.7 on 2026-12-24. 89 products ended dearer, 34 cheaper, 1,790 at the same price.
- Most of the rise came on 2026-12-17, when 115 products went up at once, mainly Lock&Lock (21 products, +30% on average), Damas and PEAFLO.
- Since 2026-12-16 the DWH holds 542 price changes on 288 products; half of them are smaller than 3.9%.
- 31 drops of 30% or more since 2026-11-16 raised an alert; 5 of them only reflect another seller taking over the page (`SELLER_CHANGE`).
- **Recommendation:** price moves come in batches by brand, so watch brands rather than single SKUs.
- Three days are missing (2026-12-20, 22 and 25) and eleven days say nothing about seasonality.
