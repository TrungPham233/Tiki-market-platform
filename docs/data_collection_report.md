# 📋 Data Audit & Ingestion Quality Report

This report summarizes the health, distribution, and completeness of raw data collected from Tiki API.

## 1. Products Dataset (`products_20261226.jsonl`)

- **Total Products Collected:** 2,321
- **Price Range:** 8,000 VND → 1,999,000 VND
- **Median Price:** 419,000 VND | **Average Price:** 434,069.0 VND
- **Average Rating:** 4.49 ⭐
- **Missing/Unknown Brand:** 0.0%
- **Missing Price:** 0.0%

### Top 5 Brands by Product Count
| Brand | Product Count |
|---|---:|
| SMY | 134 |
| MINIIN | 93 |
| Sunhouse | 90 |
| Philips | 77 |
| NaMilux | 76 |

### Top 5 Sellers by Product Count
| Seller | Product Count |
|---|---:|
| Tiki Trading | 254 |
| Unknown | 208 |
| SMY (Tp.HCM) | 150 |
| Home Star Store | 134 |
| Telovietnam | 78 |

## 2. Customer Reviews Dataset (10 file(s))

- **Total Reviews Collected:** 9,614
- **Reviews with empty content:** 47.2%

### Rating Distribution
| Stars | Count |
|---|---:|
| 1 ⭐ | 597 |
| 2 ⭐ | 179 |
| 3 ⭐ | 346 |
| 4 ⭐ | 1,433 |
| 5 ⭐ | 7,059 |
