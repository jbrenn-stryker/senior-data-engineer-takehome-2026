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

Use the sections below to document your work.

### Time Spent

Approximately 6 to 7h. The setup time took me a few tries since I was getting some errors with the airflow setup in Docker.

### Material used.
I used some external documentation for this exercise:
- https://airflow.apache.org/docs/apache-airflow/1.10.9/howto/operator/python.html (Python Operator)
- https://airflow.apache.org/docs/apache-airflow-providers-postgres/5.2.2/operators/postgres_operator_howto_guide.html (Postgres Operator)
- https://airflow.apache.org/docs/apache-airflow/1.10.8/_api/airflow/operators/postgres_operator/index.html
- https://docs.docker.com/desktop/setup/install/windows-install/
- https://developers.google.com/public-data/docs/canonical/states_csv?hl=es-419 (Free public data to get some coords from US.)


### Assumptions

List any assumptions you made and how they influenced your design choices.
Assumptions: 
-> The primary key of main historical table was designed to be incremental.
-> For the weather table created, I treated it like a catalog , hence, there cannot be duplicates.
-> Another asumption I made was that new functionalities could be added, hence, I chose to create new folders to make the project modular. For instance, I create the RestApi class as a service with the idea that some other requests could be created to handle the API data.
-> I intentionally omitted some columns from the API that did not seem important for analysis since they are mainly API internal metadata.

### Tradeoffs & Design Decisions

Describe key decisions you made and alternatives you considered.
- One of the alternatives I was considering when designing the data model, was to create more relational tables that could be useful when doing analysis.
- Another alternative was to create an additional DAG that would handle materialized views creation to allow users to query the data they need for aggregations or some other different use cases.

### Next Steps / Improvements

What would you implement next with more time?
Examples:

- Incremental loads
For incremental loads, I would definetely add another column called 'updated_ts' within the db with the datetime when the api call was made.

- Schema evolution handling
The best approach I could think of , is to handle the schema dinamic evolution with YAML files, where you can easily specify new columns or even delete/update existing columns, so when the api call is made, you can compare it with the yaml file and only pick the columns that are in the YAML.

- Testing strategy
To test , it is important to think as the data analyst and run some aggregations/time-series queries to simulate the real world scenario.

- Observability / monitoring
For monitoring , a way to handle it would be with automated balance and control checks to check the data counts and the creation of an email notification system through airflow operators to send automated emails to users, and also add some validations that could check if the data was ingested correctly or if the data is corrupted somehow.

- Performance optimizations
If the datasource gets bigger, then I would consider multithreading when pulling data from the API since it is faster and could speed-up the data load process. 


### Instructions to the Evaluator

None.

---

Thank you for taking the time to complete this exercise.
We look forward to discussing your approach and design decisions.
