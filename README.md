# 📊 SuperStore End-to-End Data Analytics & Automation Pipeline

**Author:** Vicky

---

## 📌 Project Overview

This project demonstrates an **end-to-end data engineering and analytics pipeline** built on the SuperStore sales dataset.
The pipeline ingests raw data, cleans and transforms it, generates business-level insights, automates execution using Apache Airflow, visualizes insights in Power BI, and sends automated email reports and alerts.

The goal of this project is to show how **raw business data can be converted into actionable insights** using a scalable, automated, and production-style architecture.

---

## 🎯 Business Problem

The SuperStore dataset contains valuable sales information, but in its raw form:

* Data is unclean and inconsistent
* No structured data layers exist
* No automated execution or monitoring
* Business users lack clear insights into sales, profit, and losses

This project addresses these challenges by building a **layered data pipeline with automation and reporting**.

---

## 🧱 Architecture Overview

**High-level flow:**

```
Raw Data
   ↓
Bronze Layer (Raw Ingestion)
   ↓
Silver Layer (Cleaning & Transformation)
   ↓
Gold Layer (Business Aggregations)
   ↓
Apache Airflow (Orchestration & Automation)
   ↓
Power BI Dashboards + Email Reports
```

---

## 🛠️ Technology Stack

* **Databricks** – Data processing and storage
* **Delta Lake** – ACID-compliant data layers
* **Apache Airflow** – Pipeline orchestration and automation
* **Databricks SQL Warehouse** – Querying Gold tables
* **Power BI** – Business dashboards and visualizations
* **Email (SMTP)** – Automated reporting and alerts

---

## 📂 Data Pipeline Layers

### 🟤 Bronze Layer – Raw Ingestion

* Stores raw SuperStore data exactly as received
* No transformations applied
* Schema preserved for traceability and auditing
* Acts as the single source of truth

---

### ⚪ Silver Layer – Data Cleaning & Transformation

Cleaning and transformation are performed **only in the Silver layer**.

**Key operations:**

* Removed duplicate records
* Handled missing and null values
* Standardized date formats
* Corrected data types
* Created analytics-ready structure

**Why Silver Layer?**

* Improves data quality
* Ensures consistency
* Prepares data for business logic

---

### 🟡 Gold Layer – Business Aggregations

The Gold layer contains **business-ready aggregated tables**.

**Examples of Gold tables:**

* `gold_sales_summary`

  * Total sales
  * Total profit
  * Average profit margin
* `gold_loss_products`

  * Loss-making sub-categories
  * Total loss per category

These tables are optimized for:

* BI dashboards
* Reporting
* Business decision-making

---

## 🔄 Orchestration with Apache Airflow

The entire pipeline is automated using **Apache Airflow**.

### DAG Flow

```
validate_inputs
    ↓
run_databricks_job
    ↓
validate_outputs
    ↓
send_sales_statistics_email
    ↓
DAG success / failure status email
```

### What Airflow Handles

* End-to-end execution
* Dependency management
* Monitoring and retries
* Email notifications

---

## 📧 Automated Email Notifications

Two types of emails are implemented:

### 1️⃣ DAG Status Email

Sent after DAG completion:

* ✅ Success email when pipeline completes
* ❌ Failure email when pipeline fails

**Contains:**

* DAG name
* Execution time
* Failed task (if any)
* Error reason and logs link

---

### 2️⃣ Sales & Loss Statistics Email

Sent only when the pipeline succeeds.

**Contains full business insights:**

* Total Sales
* Total Profit
* Average Profit Margin
* Total Loss
* Loss-making sub-categories
* Worst-performing category

This allows stakeholders to receive insights **directly via email** without logging into Databricks or Power BI.

---

## 📊 Power BI Dashboards

### 📈 Dashboard 1 – Sales Performance Overview

**Focus:** Overall business health

**KPIs & Visuals:**

* Total Sales
* Total Profit
* Average Profit Margin
* Sales trend over time
* Sales by region and category

---

### 📉 Dashboard 2 – Loss & Risk Analysis

**Focus:** Negative aspects and risk identification

**KPIs & Visuals:**

* Total Loss
* Loss-making sub-categories
* Loss distribution by category
* Discount vs profit impact

These dashboards help identify:

* High-performing segments
* Loss-driving areas
* Optimization opportunities

---

## ✅ Key Outcomes & Insights

* Improved data quality through structured layers
* Automated pipeline reduced manual effort
* Clear visibility into sales and profitability
* Identified loss-making categories and risk areas
* Enabled data-driven decision-making

---

## 🚀 Future Enhancements

* Real-time data ingestion
* Predictive sales forecasting
* Anomaly detection on losses
* Role-based Power BI dashboards
* Integration with Slack / Teams alerts

---

## 🏁 Conclusion

This project demonstrates how a **modern data engineering pipeline** can transform raw data into valuable business insights using automation, analytics, and visualization.
It follows industry best practices and is designed to be scalable, maintainable, and production-ready.

---

## 🙏 Thank You

Thank you for reviewing this project.
Feel free to explore the code, dashboards, and automation logic.

**Author:** Vicky

