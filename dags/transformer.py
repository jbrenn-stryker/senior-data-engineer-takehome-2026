from datetime import datetime, timedelta

# The DAG object; we'll need this to instantiate a DAG
from airflow import DAG

# Operators; we need this to operate!
from airflow.providers.postgres.operators.postgres import PostgresOperator

# These args will get passed on to each operator
# You can override them on a per-task basis during operator initialization
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['airflow@example.com'],
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}
with DAG(
        'transformer',
        default_args=default_args,
        description='To transform the raw current weather to a modeled dataset',
        schedule_interval=timedelta(minutes=5),
        start_date=datetime(2021, 1, 1),
        catchup=False,
        tags=['take-home'],
) as dag:

    # @TODO: Fill in the below
    t1 = PostgresOperator(
    task_id="create_modeled_dataset_table",
    postgres_conn_id="postgres_default",
    sql="""
    CREATE TABLE IF NOT EXISTS current_weather (
        id BIGSERIAL PRIMARY KEY,
        city_name VARCHAR(100),
        country_code VARCHAR(10),
        observation_ts TIMESTAMP,
        temperature NUMERIC(10,2),
        feels_like NUMERIC(10,2),
        humidity INTEGER,
        pressure INTEGER,
        wind_speed NUMERIC(10,2),
        weather_main VARCHAR(100),
        weather_description VARCHAR(255),
        temperature_bucket VARCHAR(20),
        ingestion_ts TIMESTAMP

    );
    """
    )

    # @TODO: Fill in the below
    t2 = PostgresOperator(
    task_id="transform_raw_into_modelled",
    postgres_conn_id="postgres_default",
    sql="""

    DELETE FROM current_weather;

    INSERT INTO current_weather
    (
        city_name,
        country_code,
        observation_ts,
        temperature,
        feels_like,
        humidity,
        pressure,
        wind_speed,
        weather_main,
        weather_description,
        temperature_bucket,
        ingestion_ts
    )

    SELECT
        city_name,
        country_code,
        observation_ts,
        temperature,
        feels_like,
        humidity,
        pressure,
        wind_speed,
        weather_main,
        weather_description,

        CASE
            WHEN temperature < 15 THEN 'Cold'
            WHEN temperature BETWEEN 15 AND 25 THEN 'Mild'
            ELSE 'Hot'
        END,

        ingestion_ts

    FROM raw_current_weather;
    """
    )
    t1 >> t2