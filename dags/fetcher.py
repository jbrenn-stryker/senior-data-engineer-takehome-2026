# General libraries.
from datetime import datetime, timedelta, timezone
import requests
import time
import pandas as pd

# Libraries required for communication and use of Airflow.
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator

# These args will get passed on to each operator.
# You can override them on a per-task basis during operator initialization.
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email': ['airflow@example.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=15),
}

# Variables required for the execution of the DAG.
today_ts = datetime.now(timezone.utc)

# DAG.
with DAG(
        'fetcher',
        default_args=default_args,
        description='To fetch the weather data',
        schedule_interval=timedelta(days=1),
        start_date=datetime(2021, 1, 1),
        catchup=False,
        tags=['take-home'],
) as dag:

    def get_weather_data(state, city, latitude, longitude, limit=1):
        # Obtain variables from airflow.
        API_key = Variable.get("weather_key")
        units = Variable.get("weather_units")
        language = Variable.get("weather_language")
        
        # Obtain the weather data data from Weather API.
        url_weather = f'https://api.openweathermap.org/data/2.5/weather?lat={latitude}&lon={longitude}&units={units}&lang={language}&appid={API_key}'
        response_weather= requests.get(url_weather)
        json_data = response_weather.json()
        
        #Row for add in final dataframe
        return {
            "location_id": json_data["id"],
            "json_data": json_data,
            "load_user": "USER TEST",
            "load_dt": today_ts.strftime("%Y-%m-%d"),
            "load_ts": today_ts.strftime("%Y-%m-%d %H:%M:%S"),
        }
     
    def get_all_api_data():
        # Connection with PostgreSQL.
        sql_connection = PostgresHook(postgres_conn_id="postgres_connection")
        
        # @TODO: Implement dynamic querying to make a scalable request.
        df_locations = sql_connection.get_pandas_df("""
        SELECT			location_id, latitude, longitude, state, city
        FROM 			public.locations 
        WHERE 			country = 'CR'
        AND 			location_id  NOT IN (
                            SELECT location_id 
                            FROM public.raw_current_weather 
                            WHERE load_dt = CURRENT_DATE
                        );
        """)
       
        # Cycle for consuming API data.
        weather_rows = []
        start_request = time.time() # To control the limit request per minute.
        df_weather = pd.DataFrame(columns=["location_id","json_data","load_user","load_dt","load_ts"])
        
      
        try:
            for i, row in df_locations.iterrows():
                temp_row = get_weather_data(row['state'],row['city'],row['latitude'],row['longitude'])
                weather_rows.append(temp_row)
                
                # To control the limit request per minute.  
                pass_time = time.time() - start_request
                sleep_time = max(1 - pass_time, 0)
                time.sleep(sleep_time)
            
            df_weather = pd.DataFrame(weather_rows)
            
        except Exception as e:
            # @TODO: Implement error capture to prevent data loss.
            pass
		
        # Return result data.
        return df_weather.to_dict(orient="records")
		
    t1 = PostgresOperator(
        task_id="create_raw_dataset",
        postgres_conn_id="postgres_connection",
        sql="""
           CREATE TABLE IF NOT EXISTS public.raw_current_weather (
                location_id BIGINT,
                json_data JSONB,
                load_user VARCHAR(128),
                load_dt DATE,
                load_ts TIMESTAMP
            );
          """,
    )
    
    t1_1 = PostgresOperator(
    task_id="create_unique_constraint",
    postgres_conn_id="postgres_connection",
    sql="""
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1
                FROM pg_constraint
                WHERE conname = 'raw_current_weather_unique'
            ) THEN
                ALTER TABLE public.raw_current_weather
                ADD CONSTRAINT raw_current_weather_unique 
                UNIQUE (location_id, load_dt);
            END IF;
        END
        $$;
    """,
    )

    t2 = PythonOperator(
        task_id='ingest_api_data',
        python_callable=get_all_api_data
    )

    t3 = PostgresOperator(
        task_id="store_dataset",
        postgres_conn_id="postgres_connection",
        sql="""
            INSERT INTO raw_current_weather (
                location_id,
                json_data,
                load_user,
                load_dt,
                load_ts
            )
            SELECT
                location_id,
                json_data::jsonb,
                load_user,
                load_dt::date,
                load_ts::timestamp
            FROM json_to_recordset(
                '{{ ti.xcom_pull(task_ids="ingest_api_data") | tojson }}'
            ) AS x(
                location_id bigint,
                json_data json,
                load_user text,
                load_dt text,
                load_ts text
            )
            ON CONFLICT (location_id, load_dt) DO NOTHING;
        """,
    )

    t1 >> t1_1 >> t2 >> t3