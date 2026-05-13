from datetime import datetime, timedelta
import sys
import os

# Ensuring the 'include' directory is in the Python path for Airflow
sys.path.append(os.path.join(os.path.dirname(__file__), '..'))

from include.api_client import WeatherClient
from include.db_ops import PostgresManager

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def fetch_weather_logic():
    """
    Task logic to fetch data from API and return it for XComs.
    """
    client = WeatherClient()
    cities = ["Heredia,CR", "San Jose,CR", "Alajuela,CR", "Cartago,CR", "Liberia,CR"]

    all_weather_data = []
    for city in cities:
        data = client.get_current_weather(city)
        if data:
            all_weather_data.append(data)
    return all_weather_data

def store_weather_logic(ti):
    """
    Task logic to retrieve data from XComs and persist it to the Bronze layer.
    """
    raw_json_list = ti.xcom_pull(task_ids='ingest_api_data')
    
    if not raw_json_list:
        raise ValueError("No data received from the API fetch task.")
        
    db = PostgresManager()
    db.save_to_bronze(raw_json_list)

with DAG(
        'fetcher',
        default_args=default_args,
        description='Ingestion pipeline for OpenWeather raw data (Bronze Layer)',
        schedule_interval='@hourly',
        start_date=datetime(2026, 1, 1),
        catchup=False,
        tags=['stryker', 'bronze'],
) as dag:

    # Task 1: Ensure the Bronze table exists (DDL)
    t1 = PostgresOperator(
        task_id="create_bronze_table",
        postgres_conn_id='postgres_default',
        sql="""
            CREATE TABLE IF NOT EXISTS weather_bronze (
                id SERIAL PRIMARY KEY,
                raw_content JSONB NOT NULL,
                ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
        """,
    )

    # Task 2: Extract data from OpenWeatherMap
    t2 = PythonOperator(
        task_id='ingest_api_data',
        python_callable=fetch_weather_logic,
    )

    # Task 3: Load data into the Bronze table
    t3 = PythonOperator(
        task_id="store_dataset",
        python_callable=store_weather_logic,
    )

    # Workflow definition
    t1 >> t2 >> t3