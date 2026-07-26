# Retail Lakehouse ETL Platform

A production-inspired Retail Lakehouse ETL pipeline built using **Python** and **PySpark** following the **Medallion Architecture (Bronze, Silver, and Gold)**. The pipeline ingests customer data, performs schema and data quality validations, transforms records into analytics-ready datasets, and includes centralized logging and pipeline execution monitoring to simulate production-grade Data Engineering practices.

---

## Project Overview

The **Retail Lakehouse ETL Platform** is a modular batch ETL project designed using the **Medallion Architecture** (Bronze, Silver, and Gold).

The pipeline reads customer data from the Landing layer, validates the input file and schema, performs multiple data quality checks, routes invalid records to a Reject layer, transforms valid records into standardized datasets, and finally produces analytical summaries for reporting.

The project also includes centralized logging, runtime monitoring, and execution metrics to simulate production-grade Data Engineering practices.

---

## Features

- Modular ETL pipeline architecture
- Medallion Architecture (Bronze, Silver, Gold)
- File validation before ingestion
- Schema validation
- Required field validation
- Duplicate record detection
- Business rule validation
- Reject layer for invalid records
- Data cleaning and standardization
- Data type casting
- Metadata generation
- Business-ready Gold layer aggregations
- Centralized logging
- Pipeline execution metrics
- Pipeline status tracking
- Configuration-driven design

---









                           Retail Lakehouse ETL Platform

                                customers.csv
                                      │
                                      ▼
                            File Validation
                                      │
                                      ▼
                          Schema Validation
                                      │
                                      ▼
                     Data Quality Validation
          (Required │ Duplicate │ Business Rules)
                         │                  │
                Valid Records        Invalid Records
                      │                     │
                      ▼                     ▼
                Bronze Layer         Reject Layer
                      │
                      ▼
                Silver Layer
      (Trim │ Standardize │ Cast │ Metadata)
                      │
                      ▼
                 Gold Layer
      (City Level Business Summary)
                      │
                      ▼
            Analytics Ready Dataset

──────────────────────────────────────────────────────────────

          Logging ✓
          Pipeline Metrics ✓
          Execution Summary ✓






## Project Structure

![project-structure.png](images/project-structure.png)

```text
retail-lakehouse-platform/
│
├── config/
│   └── config.py
│
├── data/
│   ├── landing/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── reject/
│
├── logs/
│   └── retail_lakehouse.log
│
├── src/
│   ├── gold/
│   │   ├── aggregator.py
│   │   └── gold_pipeline.py
│   │
│   ├── ingestion/
│   │   └── reader.py
│   │
│   ├── infrastructure/
│   │   ├── logger.py
│   │   └── spark_session.py
│   │
│   ├── monitoring/
│   │   ├── metrics.py
│   │   └── status.py
│   │
│   ├── silver/
│   │   ├── silver_pipeline.py
│   │   └── transformer.py
│   │
│   ├── validation/
│   │   ├── data_quality_validator.py
│   │   ├── schema_validator.py
│   │   ├── validation_engine.py
│   │   └── validator.py
│   │
│   └── writer/
│       └── writer.py
│
├── main.py
├── requirements.txt
└── README.md
```


├── data/
│   ├── landing/
│   │   └── customers.csv
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── reject/


## Technology Stack

| Category | Technologies |
|----------|--------------|
| Language | Python |
| Processing Engine | PySpark |
| Storage Format | CSV, Parquet |
| Architecture | Medallion Architecture (Bronze, Silver, Gold) |
| Data Processing | Batch ETL |
| Logging | Python Logging |
| Version Control | Git, GitHub |
| Development Environment | VS Code, Ubuntu |




## ETL Workflow

The pipeline follows the Medallion Architecture to progressively improve data quality and prepare analytics-ready datasets.

### 1. Landing Layer

- Receives raw customer data in CSV format.
- Acts as the source for the ETL pipeline.

### 2. Validation Layer

Before ingestion, the pipeline performs multiple validation checks:

- File validation
- Schema validation
- Required column validation
- Duplicate record validation
- Business rule validation

Invalid records are redirected to the **Reject Layer** along with validation details.

### 3. Bronze Layer

- Stores validated raw data.
- Preserves the original business information.
- Writes data in Parquet format.

### 4. Silver Layer

Applies data cleansing and standardization.

Transformations include:

- Trim whitespace
- Standardize text columns
- Cast data types
- Add processing metadata

### 5. Gold Layer

Creates business-ready datasets by performing aggregations.

Current implementation generates:

- Total customers per city
- Average customer age
- Customer names grouped by city

### 6. Monitoring

The pipeline also records:

- Pipeline status
- Run ID
- Execution time
- Source record count
- Valid record count
- Rejected record count
- Bronze output count
- Silver output count
- Gold output count




## Validation Rules

The pipeline performs the following data quality validations before processing records.

| Validation | Description |
|------------|-------------|
| File Validation | Verifies file existence, extension, and non-empty input |
| Schema Validation | Ensures the input schema matches the expected schema |
| Required Columns | Detects NULL values in mandatory columns |
| Duplicate Validation | Identifies duplicate records using configured unique columns |
| Business Rule Validation | Validates customer age between 0 and 120 |




## Pipeline Monitoring

The project includes a custom monitoring framework that tracks pipeline execution.

Captured metrics include:

- Pipeline status
- Run ID
- Pipeline start time
- Pipeline end time
- Total execution time
- Source records processed
- Valid records
- Rejected records
- Bronze records
- Silver records
- Gold records

A structured execution summary is written to the application logs after every pipeline run.





## How to Run

### Clone the Repository

```bash
git clone https://github.com/testitnow177/retail-lakehouse-platform.git
```

### Navigate to the Project

```bash
cd retail-lakehouse-platform
```

### Create Virtual Environment

```bash
python -m venv venv
```

### Activate Virtual Environment

**Linux / macOS**

```bash
source venv/bin/activate
```

**Windows**

```cmd
venv\Scripts\activate
```

### Install Dependencies

```bash
pip install -r requirements.txt
```

### Run the Pipeline

```bash
python main.py
```



============================================================
Pipeline Summary
============================================================

Pipeline Name      : Retail Lakehouse ETL Platform
Run ID             : 20260727_023941
Status             : SUCCESS

Runtime Information
------------------------------------------------------------
Start Time         : 2026-07-27 02:39:41
End Time           : 2026-07-27 02:39:57
Execution Time     : 16.09 seconds

Record Metrics
------------------------------------------------------------
Source Records     : 100
Valid Records      : 93
Rejected Records   : 7

Output Metrics
------------------------------------------------------------
Bronze Records     : 93
Silver Records     : 93
Gold Records       : 51
============================================================

![metrics_logs.png](images/metrics_logs.png)











## Gold Layer Output

The Gold layer contains aggregated, analytics-ready data. In this project, customer-level records are grouped by **city** to generate business summaries such as total customers, average age, and customer names.

![Gold Layer Output](images/golden_layer_output.png)

### Sample Gold Layer Output


```text
============================================================
Pipeline Summary
============================================================

Pipeline Name      : Retail Lakehouse ETL Platform
Run ID             : 20260727_031919
Status             : SUCCESS

Runtime Information
------------------------------------------------------------
Start Time         : 2026-07-27 03:19:19
End Time           : 2026-07-27 03:19:36
Execution Time     : 16.14 seconds

Record Metrics
------------------------------------------------------------
Source Records     : 100
Valid Records      : 93
Rejected Records   : 7

Output Metrics
------------------------------------------------------------
Bronze Records     : 93
Silver Records     : 93
Gold Records       : 25
============================================================
```









## Future Enhancements

- Support multiple datasets
- Add Spark Structured Streaming
- Integrate Apache Kafka
- Store data in AWS S3
- Schedule pipelines using Apache Airflow
- Add unit tests with PyTest
- Containerize using Docker
- Add CI/CD using GitHub Actions
- Export pipeline metrics to Prometheus or CloudWatch



## Skills Demonstrated

- Python
- PySpark
- Spark SQL
- ETL Pipeline Development
- Medallion Architecture
- Data Validation
- Data Quality
- Data Transformation
- Batch Processing
- Parquet
- Logging
- Pipeline Monitoring
- Git
- GitHub


## GitHub Repository

The Retail Lakehouse ETL Platform is maintained on GitHub with complete source code, project documentation, execution screenshots, and version history.

![GitHub Repository](images/github-repository-home.png)






## Author

Ajay Kumar

Aspiring Data Engineer

- GitHub: https://github.com/testitnow177
