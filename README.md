```

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Application and pipeline development |
| Apache Spark / PySpark 3.5.8 | Distributed data processing |
| Delta Lake 3.2.1 | Transactional lakehouse storage |
| Microsoft SQL Server | Analytical data warehouse |
| T-SQL | SQL analytics and reporting views |
| JDBC | PySpark to SQL Server connectivity |
| Power BI Desktop | Business intelligence dashboard |
| pytest | Automated testing |
| Git and GitHub | Version control |

## 4. Key Engineering Capabilities

### Data Ingestion and Transformation
- Batch-based source data generation.
- Bronze ingestion.
- Silver ingestion and transformation.
- Schema enforcement and data validation.
- Data quality checks.

### Gold Data Engineering
- Customer and product dimensions.
- Date dimension.
- Sales fact table.
- Shipment fact table.
- Customer Slowly Changing Dimension Type 2 (SCD Type 2).
- Reusable dimension transformation utilities.

### Pipeline Orchestration
- Dependency-aware Silver pipeline execution.
- Gold pipeline orchestration.
- Batch control and execution tracking.
- Pipeline audit support.
- Retry handling and failure management.

### SQL Server Analytics

The project integrates Gold datasets with Microsoft SQL Server using JDBC.

Six analytical views:

1. `vw_monthly_revenue_growth`
2. `vw_customer_lifetime_value`
3. `vw_top_products`
4. `vw_delivery_performance`
5. `vw_customer_segmentation`
6. `vw_sales_shipment_performance`

### Power BI Dashboard

The report provides insights into:
- Revenue performance and monthly trends.
- Revenue growth.
- Customer lifetime value.
- Customer segmentation.
- Top-performing products.
- On-time delivery performance.
- Carrier performance.
- Monthly late shipments.

Report: `reports/Global_Supply_Chain_Revenue_Intelligence.pbix`

## 5. Repository Structure

```text
global-supply-chain-lakehouse/
├── config/
├── data/
│   ├── raw/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── docs/
│   └── data_model/
├── drivers/
├── reports/
├── scripts/
├── sql/
├── src/
│   ├── ingestion/
│   ├── transformations/
│   ├── orchestration/
│   ├── data_quality/
│   ├── business_rules/
│   └── utilities/
├── tests/
├── publish_gold_to_mssql.py
├── test_mssql_connection.py
├── requirements.txt
└── README.md
```

## 6. Local Environment Setup

### Prerequisites
- Python 3.11
- Java 17
- Apache Spark 3.5.8
- Microsoft SQL Server
- Power BI Desktop (for report development)

### Clone the Repository

```bash
git clone https://github.com/kgkgireeshgithub/global-supply-chain-lakehouse.git
cd global-supply-chain-lakehouse
```

### Create Virtual Environment

```bash
python3.11 -m venv .venv-linux
source .venv-linux/bin/activate
```

### Install Dependencies

```bash
pip install --upgrade pip
pip install -r requirements.txt
```

## 7. Pipeline Execution

Run commands from the project root.

### Step 1: Generate Source Data

```bash
python scripts/generate_source_data.py
```

Generates synthetic CSV files under `data/raw/`.

### Step 2: Bronze Ingestion

```bash
python scripts/run_bronze_ingestion.py
```

### Step 3: Silver Ingestion

```bash
python scripts/run_silver_ingestion.py
```

### Step 4: Silver Pipeline

```bash
python scripts/run_silver_pipeline.py --batch-id <BATCH_ID>
```

Replace `<BATCH_ID>` with the actual Bronze batch ID.

### Step 5: Gold Customer Pipeline

```bash
python scripts/run_gold_pipeline.py --batch-id <BATCH_ID>
```

This entry point runs the Gold customer SCD Type 2 pipeline.

Gold date dimension, sales fact, and shipment fact implementations are maintained in their respective transformation and orchestration modules.

## 8. Microsoft SQL Server Integration

The project uses Microsoft SQL Server as its analytical warehouse.

JDBC driver:

`drivers/mssql-jdbc-13.6.3.jre11.jar`

Configure the SQL Server connection for your local environment before running the publishing script.

Example environment variables:

```bash
export MSSQL_HOST=<SQL_SERVER_HOST>
export MSSQL_PORT=1433
export MSSQL_DATABASE=GlobalSupplyChainDW
export MSSQL_USER=<SQL_LOGIN>
export MSSQL_PASSWORD=<SQL_PASSWORD>
```

Never commit credentials or environment-specific secrets to GitHub.

Test connectivity:

```bash
python test_mssql_connection.py
```

Publish Gold datasets:

```bash
python publish_gold_to_mssql.py
```

The publishing script uses JDBC to write configured Gold datasets into SQL Server. Review its write mode before rerunning against an existing database.

## 9. SQL Analytics

Execute `sql/analytics_views.sql` in the `GlobalSupplyChainDW` database.

The script creates six analytical views for revenue, customer, product, and shipment reporting.

## 10. Power BI Dashboard

Open:

`reports/Global_Supply_Chain_Revenue_Intelligence.pbix`

Connect to the SQL Server database containing the analytical views.

The report uses currency-specific analysis where applicable. Revenue values from different currencies should not be added together without currency conversion.

Power BI Desktop supports local report development. Cloud publishing is not required to inspect the PBIX report locally.

## 11. Testing and Validation

Run the complete test suite:

```bash
pytest -q
```

Focused Gold orchestration and transformation validation:

```bash
pytest -q \
tests/orchestration/test_gold_batch_control.py \
tests/orchestration/test_gold_pipeline_runner.py \
tests/orchestration/test_gold_product_pipeline.py \
tests/transformations/test_gold_date_dimension.py \
tests/transformations/test_gold_dimension_utils.py \
tests/transformations/test_gold_scd2.py
```

The focused Gold test suite completed successfully:

**81 passed**

Gold datasets were published to SQL Server and independently validated:

| Dataset | Rows |
|---|---:|
| dim_customer | 109 |
| dim_product | 60 |
| dim_date | 179 |
| fact_sales | 620 |
| fact_shipments | 306 |
| **Total** | **1,274** |

## 12. Important Notes

- Source datasets are synthetic and generated for engineering demonstrations.
- The project is developed and validated using local tools.
- Azure cloud deployment is not represented as a completed implementation.
- Microsoft SQL Server is the relational warehouse used by this project.
- Local data, credentials, backups, and runtime artifacts should not be committed.
- The Power BI PBIX file is included for portfolio demonstration.

## 13. Project Objective

Demonstrate practical Data Engineering skills through an end-to-end lakehouse implementation, including data ingestion, transformation, quality validation, orchestration, dimensional modeling, SQL analytics, and business intelligence reporting.
```