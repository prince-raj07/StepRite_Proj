# StepRight E-Commerce Data Lakehouse 🛒

An end-to-end Medallion architecture (Bronze, Silver, Gold) data lakehouse built on AWS Databricks. This project processes retail data from various sources to provide business-ready insights.

## 🛠️ Tech Stack
* **Cloud & Platform:** AWS (S3, IAM), Databricks
* **Processing:** Python (PySpark)
* **Ingestion:** Databricks Auto Loader, Lakeflow Connect
* **Governance:** Unity Catalog
* **Orchestration:** Databricks Workflows
* **CI/CD:** Databricks Asset Bundles, GitHub Actions

## 🏗️ Architecture Overview
1. **Bronze Layer:** Raw data ingestion from CDC databases, SaaS, and flat files with quarantine patterns for bad records.
2. **Silver Layer:** PySpark transformations enforcing strict data quality and cleansing rules.
3. **Gold Layer:** 5 business-critical tables (Customer 360, Revenue by Region, Clickstream Funnel, Product Performance, Fulfillment Health).

## 🚀 Key Features
* Automated incremental daily loads via multi-task DAGs.
* Fine-grained access control across catalogs.
* CI/CD automation for reliable deployments.
