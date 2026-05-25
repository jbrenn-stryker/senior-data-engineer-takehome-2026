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

Approximate total time spent on the exercise.
Include any learning or research time if applicable.

--- Approx 3 hours
I spent most of the time setting up all the enviroment, learning about the OpenWeatherMap API, doing tests on the Dags, and also validating the workflow between airflow and postgre.

### Assumptions

List any assumptions you made and how they influenced your design choices.

---

API Calls are availables and returns the expected fields
Polling the API every 5min was enough for the exercise.
I only use one city for the exercise I consider that was enough to demostrate the data ingestion and trasformations.
I use postgre for both raw and trasformed datasets without introducing complexity
The historical weather observations are retained for future analysis

### Tradeoffs & Design Decisions

Describe key decisions you made and alternatives you considered.

---
I decided to keep the solution simple and focus on creating efficient and clear separation betweeen ingestion and transformation.
Basically the pipeline follow the next flow: OpenWeatherMap API -> raw_current_weather -> current_weather

The raw table stores the data from the API, with the full JSON result. Doing this makes it simple to toubleshoot any possible issues and also handle future schema changes.
The current table was created with the porpuse of analytics and reporting, this table contains a clearer version of the data also a clearer structure and attributes such as temperature.

I consider that separating the data makes the pipeline easier to mantain and more flexible.

For purposes of this exercise I chose simple implementation and readability and easy to understand.

In a production enviroment I would implement:
Unique business keys
More logic
Incremental processing
More documentation



### Next Steps / Improvements

What would you implement next with more time?
Examples:

- Incremental loads
- Schema evolution handling
- Testing strategy
- Observability / monitoring
- Performance optimizations

---
If I had additional time, I'll probably focus on the following items.

I consider that is always imporatnt to implement incremental procesing, for example instad of processing all the available data only process the data that is recently ingested. I also consider that having unique keys and more logic to prevent workig with duplicates, when I work with data I like to do validation and quality checks to verify fields, data completeness, and also consistency before loading the data, also is really important to do more tests for the ingestion logic, and data transformation and integration, monitoring and create alerts one the most important thins when working with data implementing that would let you know if something fails and the pipeline health, also creating an efficient workflow to handle changes easily.


The goal of this implementation was to buil a simple but maintainable pipeline to demonstrate the core concepts of data engineer (data ingestion, transformation, orchestation, and analytical modeling)

### Some Queries Used

Average temperature
SELECT
    city_name,
    AVG(temperature) AS avg_temperature
FROM current_weather
GROUP BY city_name;

Temperature Distribution:
SELECT
    temperature_bucket,
    COUNT(*) AS observations
FROM current_weather
GROUP BY temperature_bucket;

Daily Temperature:
SELECT
    DATE(observation_ts) AS observation_date,
    AVG(temperature) AS avg_temperature
FROM current_weather
GROUP BY DATE(observation_ts);

### Instructions to the Evaluator

Provide any notes or guidance that would help someone reviewing or running your solution.

---

Thank you for taking the time to complete this exercise.
We look forward to discussing your approach and design decisions.
