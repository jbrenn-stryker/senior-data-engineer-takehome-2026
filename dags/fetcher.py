#import built-in python libraries
from datetime import datetime, timedelta
from services.rest_api import RestAPI
import pandas as pd

# The DAG object; we'll need this to instantiate a DAG
from airflow import DAG

# Operators; we need this to operate!
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator, PostgresHook

_SQL_CREATE_STM = "sql/create_tables/"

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
    
    weather_instance = RestAPI()
    
    def _read_all_cities_from_csv():
        df = pd.read_csv("plugins/data/dummy_data.csv", skipinitialspace=True)
        
        df.columns.str.strip()
        
        coords = list(zip(df['latitude'], df['longitude']))
        
        for lat, lon in coords:
            weather_instance._get_weather_data_from_api(
                lat=lat,
                lon=lon
            )
    

    t2 = PythonOperator(
        task_id='ingest_api_data',
        python_callable=_read_all_cities_from_csv
    )
    
    t1= PostgresOperator(
        task_id="create_raw_dataset",
        postgres_conn_id="postgres_default",
        sql= _SQL_CREATE_STM + "raw_weather.sql"
    )

    t1 >> t2