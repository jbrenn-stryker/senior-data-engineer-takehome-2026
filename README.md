# Stryker Take-Home Project — Senior Data Engineer

**Version 3.0 | Updated: 2026-01**

***Note, the use of AI is not permmitted***

Welcome to the Stryker Senior Data Engineer take-home exercise. This repository provides a lightweight, opinionated starting point intended to simulate a realistic data engineering workload at Stryker.

This challenge is **not** about completing a large volume of code. Instead, it is designed to surface how you think about data systems, tradeoffs, modeling decisions, scalability, and long-term maintainability.

---

## Problem Overview

A common responsibility for Senior Data Engineers at Stryker is designing and maintaining robust pipelines that ingest third-party data, model it appropriately, store it efficiently, and make it available for downstream consumers such as analytics, reporting, and data science teams.

This exercise represents a simplified snapshot of that responsibility.

To reduce setup overhead, we provide scaffolding for the execution environment (Docker, Airflow, and Postgres). You are encouraged to use, modify, or replace these components if you believe an alternative approach is more appropriate—provided you clearly document your rationale.

---

## What You’ll Build

For this project, you will ingest **current weather data** from the  
[OpenWeatherMap Current Weather API](https://openweathermap.org/current).  
The free API tier is sufficient; **no paid subscription is required**.

At a high level, the system consists of:

### Core Components (Provided)

- **Airflow**  
  Used to orchestrate ingestion and transformation workflows.

- **Postgres**  
  Used as the analytical storage layer for both raw and derived datasets.  
  (You may substitute another database if you prefer.)

- **Docker / Docker Compose**  
  Used to provide a reproducible local execution environment.

---

## Data Flow Expectations

The expected flow is intentionally flexible but should generally include the following stages:

1. **Ingestion (Fetcher DAG)**

   - `fetcher.py` retrieves data from the OpenWeatherMap API.
   - Data should be validated, normalized, and cleaned as appropriate.
   - Raw or lightly processed data should be persisted to Postgres.
   - Design with **schema evolution**, **data quality**, and **idempotency** in mind.

2. **Transformation (Transformer DAG)**

   - `transformer.py` produces one or more derived datasets.
   - Transformations may be implemented in **Python**, **SQL**, or a hybrid approach.
   - Derived tables should support historical analysis and downstream analytics use cases.

3. **Consumption**
   - Assume downstream users will query both raw and transformed datasets.
   - Queries may include time-series analysis, aggregations, or feature extraction.

---

## Design Philosophy

This exercise is intentionally open-ended.

We are far more interested in:

- **How you structure the problem**
- **Why you make certain design choices**
- **How you balance simplicity vs. scalability**
- **How you communicate assumptions and tradeoffs**

Perfection is not expected. Thoughtfulness is.

> **Note:**  
> If you are uncomfortable with Docker, Airflow, or Postgres, you may replace them with alternatives (e.g., local Python execution, SQLite, dbt, etc.). Just document your decision clearly—we will ask about it during follow-up discussions.

---

## Deliverables

Please submit a GitHub pull request containing:

- Source code for:
  - Data ingestion (fetcher)
  - Data transformation logic
- SQL (or equivalent) defining your data model
- Updates to `README.md` that include:
  - Design notes
  - Assumptions
  - Tradeoffs
  - Potential next steps

---

## Evaluation Criteria

We will evaluate this submission as part of a **Senior Data Engineer** interview loop. Review will focus on:

- **Code quality**
  - Readability, structure, naming, and maintainability
- **Data modeling**
  - Schema design, normalization vs. denormalization, relationships
- **Data engineering fundamentals**
  - Idempotency, error handling, observability, performance considerations
- **Technical judgment**
  - Tooling choices and architectural tradeoffs
- **Communication**
  - Clarity of documentation and reasoning

---

## Time Expectations

We recognize that senior candidates have limited availability.

- Expected effort: **~2 hours**
- Spending more or less time is entirely your choice.
- Please note your actual time spent in the section below so we can evaluate your work fairly and in context.

If you choose to go beyond the basics (e.g., testing, schema evolution, incremental loads), that’s welcome—but not required.

---

## Use of Public Resources

We encourage you to attempt this challenge independently.

That said, real-world engineering often involves referencing documentation, blog posts, or existing solutions. If you build upon external work, please:

- Clearly note it in your comments or README
- Provide links to the original sources
- Explain what you adapted or changed

Transparency matters more than originality.

---

## Getting Started

### Environment Setup

1. Fork and clone this repository.
2. Ensure Docker Desktop is installed and running.
3. Initialize and start the environment:

```bash
# Initialize folders and Airflow user
mkdir -p ./logs ./plugins
echo -e "AIRFLOW_UID=$(id -u)" > .env

# Initialize Airflow metadata DB
docker-compose up airflow-init

# Start services
docker-compose up
```

- Airflow UI: [http://localhost:8080](http://localhost:8080)
- Username / Password: `airflow / airflow`

If you encounter issues, refer to the official Airflow Docker docs:
[https://airflow.apache.org/docs/apache-airflow/stable/start/docker.html](https://airflow.apache.org/docs/apache-airflow/stable/start/docker.html)

---

### Implementation Notes

- There are several `TODO` markers in the repository—feel free to go beyond them.
- DAG examples are adapted from the official Airflow tutorial.
- For database interactions, you may reference:

  - Airflow Postgres Operator documentation
  - Native Python DB libraries
  - Any abstraction you deem appropriate

For simplicity, you may store all datasets in the Airflow-managed Postgres instance.

---

### Apple Silicon Note

If you are using Apple hardware (M1/M2), Docker image compatibility may require additional configuration.
Reference:
[https://javascript.plainenglish.io/which-docker-images-can-you-use-on-the-mac-m1-daba6bbc2dc5](https://javascript.plainenglish.io/which-docker-images-can-you-use-on-the-mac-m1-daba6bbc2dc5)

---

## Your Notes (README.md)

Jose Daniel Barboza Campos - Data Engineer Takehome

### Time Spent

Total Duration: Approximately 9 hours.

Rationale: As this was my first experience with Apache Airflow, the timeline includes the learning curve for the orchestrator's architecture and significant troubleshooting regarding the local Docker environment.

- Airflow Initialization & Permissions: Encountered Permission Denied errors during airflow-init. Resolved by identifying the mismatch between host and container users and explicitly setting the AIRFLOW_UID in the .env file.

- Database Connectivity: Corrected network bridging issues within Docker Compose by ensuring the Airflow worker targeted the correct service name and internal port (5432).

- Module Resolution (ModuleNotFoundError): The include directory was initially invisible to the Scheduler.

  - Solution: Mapped the ./include volume in docker-compose.yaml, defined the PYTHONPATH environment variable for the container, and initialized the directory with __init__.py files to satisfy Python's module resolution logic.

---

### Assumptions

- User Types: Downstream users include both Data Scientists, who need access to raw data for exploration, and Business Analysts, who require pre-aggregated reports for decision-making.

- API Stability: The external API is considered a third-party dependency that may experience downtime or changes in its data format without notice.

- Update Frequency: An hourly data refresh is sufficient to capture regional weather trends while maintaining a cost-effective use of API and compute resources.

- Regional Standards: Reporting follows Costa Rican regional standards, using Celsius for the stakeholders.

- Data Value: The primary value of the dataset lies in its historical context; therefore, the system is expected to accumulate data over time rather than just providing the current status.

- Event Time: The timestamp provided by the source is the authoritative time of observation and serves as the basis for all downstream calculations and deduplication.

---

### Tradeoffs & Design Decisions

Medallion Architecture (Bronze, Silver, Gold):
- Decision: I implemented a layered data structure.
- Tradeoff: It increases the number of tables, but it ensures data lineage and allows us to re-process data from the raw layer if business logic changes.

ELT Pattern (Extract, Load, Transform):
- Decision: Raw data is loaded into the database before any transformation.
- Tradeoff: This shifts the processing load to the database engine (PostgreSQL), which is more efficient for current data volumes and keeps the Airflow tasks lightweight and easier to maintain.

JSONB Storage in Bronze:
- Decision: API responses are stored as JSONB blobs.
- Tradeoff: It requires more parsing logic in the Silver layer, but it prevents the ingestion pipeline from breaking if the API provider adds or changes fields.

Batch Ingestion:
- Decision: I used batch inserts (insert_rows) instead of individual row updates.
- Tradeoff: It adds a small amount of complexity to the Python code but significantly reduces database overhead and network latency, making the system production-ready.

SQL-Based Transformations:
- Decision: Unit conversions and daily aggregates are handled via SQL.
- Tradeoff: While Python/Pandas is more flexible for complex logic, SQL is more performant for relational data and much easier for cross-functional teams to audit.

---

### Next Steps / Improvements

- Incremental Loading: Transition from "Full Refresh" to an incremental strategy using a watermark (based on observation time) to reduce compute costs as the dataset grows.

- Automated Data Quality: Implement a framework like Great Expectations to validate data ranges (e.g., humidity between 0-100%) and schema integrity before data reaches the Gold layer.

- Alerting & Monitoring: Integrate Slack or Email notifications for DAG failures and implement a dashboard to track "Data Freshness" and ingestion health.

- Database Optimization: Add indexing on city_name and measured_at columns to ensure high query performance for time-series analysis.

- Testing Strategy: Develop unit tests for the Python API client and end-to-end integration tests for the Airflow DAGs to ensure code reliability.

- CI/CD Pipeline: Automate the deployment and testing process to ensure that any changes to the transformations or infrastructure are validated before reaching production.

---

### Instructions to the Evaluator

1. Environment Setup: Execute docker-compose up to initialize the Airflow, PostgreSQL, and Worker containers. Ensure the .env file is configured with the correct AIRFLOW_UID to avoid permission issues.

2. API Configuration: Verify that the OpenWeatherMap API Key is active and correctly placed in the api_client.py or set as an Airflow Variable.

3. Workflow Execution:

- Step 1: Trigger the fetcher DAG. This will extract real-time weather data for 5 major cities in Costa Rica and populate the Bronze layer.

- Step 2: Trigger the transformer DAG. This will execute the cleaning, normalization, and aggregation logic for the Silver and Gold layers.

4. Data Verification:

- The final analytical results can be queried directly in the database:

- SELECT * FROM weather_gold ORDER BY avg_temp_celsius DESC;

- You can audit the data quality by checking the sample_size column in the Gold layer, which shows the number of successful observations captured per day.

---

