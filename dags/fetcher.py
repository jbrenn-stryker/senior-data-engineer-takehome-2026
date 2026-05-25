from datetime import datetime, timedelta
import time
import json
import requests

from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook

# The DAG object; we'll need this to instantiate a DAG
from airflow import DAG

# Operators; we need this to operate!
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

# These args will get passed on to each operator
# You can override them on a per-task basis during operator initialization
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['airflow@example.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
        'fetcher',
        default_args=default_args,
        description='To fetch the weather data',
        schedule_interval=timedelta(minutes=5),
        start_date=datetime(2021, 1, 1),
        catchup=False,
        tags=['take-home'],
) as dag:

    # @TODO: Add your function here. Example here:
    # https://airflow.apache.org/docs/apache-airflow/stable/_modules/airflow/example_dags/example_python_operator.html
    # Hint: How to fetch the weather data from OpenWeatherMap?
    def fetch_weather(**context):

        api_key = Variable.get("OPENWEATHER_API_KEY")

        response = requests.get(
            "https://api.openweathermap.org/data/2.5/weather",
            params={
                "q": "San Jose,CR",
                "appid": api_key,
                "units": "metric"
            },
            timeout=30
        )

        response.raise_for_status()

        payload = response.json()

        context["ti"].xcom_push(
            key="weather_payload",
            value=payload
        )

    def insert_weather(**context):

        payload = context["ti"].xcom_pull(
            task_ids="ingest_api_data",
            key="weather_payload"
        )

        postgres = PostgresHook(
            postgres_conn_id="postgres_default"
        )

        postgres.run(
            """
            INSERT INTO raw_current_weather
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
                raw_payload
            )
            VALUES
            (
                %(city_name)s,
                %(country_code)s,
                to_timestamp(%(observation_ts)s),
                %(temperature)s,
                %(feels_like)s,
                %(humidity)s,
                %(pressure)s,
                %(wind_speed)s,
                %(weather_main)s,
                %(weather_description)s,
                %(raw_payload)s::jsonb
            )
            """,
            parameters={
                "city_name": payload["name"],
                "country_code": payload["sys"]["country"],
                "observation_ts": payload["dt"],
                "temperature": payload["main"]["temp"],
                "feels_like": payload["main"]["feels_like"],
                "humidity": payload["main"]["humidity"],
                "pressure": payload["main"]["pressure"],
                "wind_speed": payload["wind"]["speed"],
                "weather_main": payload["weather"][0]["main"],
                "weather_description": payload["weather"][0]["description"],
                "raw_payload": json.dumps(payload)
            }
        )

    t1 = PythonOperator(
        task_id='ingest_api_data',
        python_callable=fetch_weather,
    )

    # @TODO: Fill in the below
    t2 = PostgresOperator(
    task_id="create_raw_dataset",
    postgres_conn_id="postgres_default",
    sql="""
        DROP TABLE IF EXISTS raw_current_weather CASCADE;

        CREATE TABLE IF NOT EXISTS raw_current_weather (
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
            raw_payload JSONB,
            ingestion_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """,
    )

    # @TODO: Fill in the below
    t3 = PythonOperator(
        task_id="store_dataset",
        python_callable=insert_weather
    )

    t1 >> t2 >> t3