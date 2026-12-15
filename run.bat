@echo off
REM ====================================================================
REM Quick Task Runner for Tiki Real-time Market Analytics Platform
REM Author: TrungPham233
REM ====================================================================

IF "%1"=="" GOTO help
IF "%1"=="test" GOTO test
IF "%1"=="crawl" GOTO crawl
IF "%1"=="medallion" GOTO medallion
IF "%1"=="dwh" GOTO dwh
IF "%1"=="dashboard" GOTO dashboard
IF "%1"=="airflow" GOTO airflow
IF "%1"=="all" GOTO all
GOTO help

:test
echo Running unit tests...
python -m pytest tests/ -v
GOTO end

:crawl
REM run.bat crawl        -> whole category (several hours)
REM run.bat crawl 2000   -> cap the listing at 2000 products
SET MAXP=
IF NOT "%2"=="" SET MAXP=--max-products %2
echo Running data collection for today (one new set of files per day)...
python data_collection/crawl_product_ids.py %MAXP%
IF ERRORLEVEL 1 GOTO crawlfail
python data_collection/crawl_product_detail.py
IF ERRORLEVEL 1 GOTO crawlfail
python data_collection/crawl_reviews.py --max-reviews-per-product 20
IF ERRORLEVEL 1 GOTO crawlfail
REM Real price changes between today's crawl and the previous one (for the alert stream)
python data_collection/detect_price_changes.py
GOTO end

:crawlfail
echo Crawl stopped: a step failed or Tiki refused the requests. See data\raw\crawl_summaries.
exit /b 1

:medallion
echo Running Medallion Pipeline (PySpark + Delta: Bronze - Silver - Quality Gate - Gold - Stream - Serving)...
python spark/run_medallion_pipeline.py
GOTO end

:dwh
echo Syncing Gold layer to Data Warehouse...
python data_warehouse/load_gold_to_postgres.py
GOTO end

:dashboard
echo Refreshing Power BI source data and regenerating PBIP visuals...
python dashboard/export_dashboard_data.py
python dashboard/generate_pbip_dashboards.py
GOTO end

:airflow
REM Docker Desktop must be running. First build takes several minutes.
echo Starting PostgreSQL, Kafka and Airflow (UI: http://localhost:8085, user admin / admin)...
docker compose up -d --build postgres kafka airflow
echo DAGs start paused. Switch on tiki_daily_market_crawl and tiki_medallion_etl_pipeline in the UI.
GOTO end

:all
echo Executing End-to-End Pipeline...
call %0 medallion
call %0 dwh
call %0 dashboard
call %0 test
echo All tasks executed successfully!
GOTO end

:help
echo Usage: run.bat [test ^| crawl [max_products] ^| medallion ^| dwh ^| dashboard ^| airflow ^| all]
echo.
echo Commands:
echo   test       Run pytest suite (unit + PySpark/Delta integration tests)
echo   crawl      Crawl today's snapshot of Tiki products + new reviews (optional product cap)
echo   medallion  Execute the PySpark + Delta Lake Medallion pipeline
echo   dwh        Sync serving-layer Parquet into PostgreSQL/SQLite Data Warehouse
echo   dashboard  Refresh Power BI source data and regenerate the PBIP report
echo   airflow    Start PostgreSQL + Airflow in Docker (daily crawl and ETL on a schedule)
echo   all        Run entire end-to-end pipeline and test suite
GOTO end

:end

