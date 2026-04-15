from datetime import datetime, timedelta
import time
import requests
import psycopg2
import os
import pandas as pd
# The DAG object; we'll need this to instantiate a DAG
from airflow import DAG
# Operators; we need this to operate!
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Retrieve API key from environment variable (set via Docker Compose)
API_KEY = os.getenv("OPENWEATHER_API_KEY")
# List of US States with coordinates
US_STATES = [
{"name": "Alabama", "lat": 32.318231, "lon": -86.902298},
{"name": "Alaska", "lat": 63.588753, "lon": -154.493062},
{"name": "Arizona", "lat": 34.048928, "lon": -111.093731},
{"name": "Arkansas", "lat": 35.20105, "lon": -91.831833},
{"name": "California", "lat": 36.778261, "lon": -119.417932},
{"name": "Colorado", "lat": 39.550051, "lon": -105.782067},
{"name": "Connecticut", "lat": 41.603221, "lon": -73.087749},
{"name": "Delaware", "lat": 38.910832, "lon": -75.52767},
{"name": "Florida", "lat": 27.664827, "lon": -81.515754},
{"name": "Georgia", "lat": 32.157435, "lon": -82.907123},
{"name": "Hawaii", "lat": 19.898682, "lon": -155.665857},
{"name": "Idaho", "lat": 44.068202, "lon": -114.742041},
{"name": "Illinois", "lat": 40.633125, "lon": -89.398528},
{"name": "Indiana", "lat": 40.551217, "lon": -85.602364},
{"name": "Iowa", "lat": 41.878003, "lon": -93.097702},
{"name": "Kansas", "lat": 39.011902, "lon": -98.484246},
{"name": "Kentucky", "lat": 37.839333, "lon": -84.270018},
{"name": "Louisiana", "lat": 30.984298, "lon": -91.962333},
{"name": "Maine", "lat": 45.253783, "lon": -69.445469},
{"name": "Maryland", "lat": 39.045755, "lon": -76.641271},
{"name": "Massachusetts", "lat": 42.407211, "lon": -71.382437},
{"name": "Michigan", "lat": 44.314844, "lon": -85.602364},
{"name": "Minnesota", "lat": 46.729553, "lon": -94.6859},
{"name": "Mississippi", "lat": 32.354668, "lon": -89.398528},
{"name": "Missouri", "lat": 37.964253, "lon": -91.831833},
{"name": "Montana", "lat": 46.879682, "lon": -110.362566},
{"name": "Nebraska", "lat": 41.492537, "lon": -99.901813},
{"name": "Nevada", "lat": 38.80261, "lon": -116.419389},
{"name": "New Hampshire", "lat": 43.193852, "lon": -71.572395},
{"name": "New Jersey", "lat": 40.058324, "lon": -74.405661},
{"name": "New Mexico", "lat": 34.51994, "lon": -105.87009},
{"name": "New York", "lat": 43.299428, "lon": -74.217933},
{"name": "North Carolina", "lat": 35.759573, "lon": -79.0193},
{"name": "North Dakota", "lat": 47.551493, "lon": -101.002012},
{"name": "Ohio", "lat": 40.417287, "lon": -82.907123},
{"name": "Oklahoma", "lat": 35.007752, "lon": -97.092877},
{"name": "Oregon", "lat": 43.804133, "lon": -120.554201},
{"name": "Pennsylvania", "lat": 41.203322, "lon": -77.194525},
{"name": "Rhode Island", "lat": 41.580095, "lon": -71.477429},
{"name": "South Carolina", "lat": 33.836081, "lon": -81.163725},
{"name": "South Dakota", "lat": 43.969515, "lon": -99.901813},
{"name": "Tennessee", "lat": 35.517491, "lon": -86.580447},
{"name": "Texas", "lat": 31.968599, "lon": -99.901813},
{"name": "Utah", "lat": 39.32098, "lon": -111.093731},
{"name": "Vermont", "lat": 44.558803, "lon": -72.577841},
{"name": "Virginia", "lat": 37.431573, "lon": -78.656894},
{"name": "Washington", "lat": 47.751074, "lon": -120.740139},
{"name": "West Virginia", "lat": 38.597626, "lon": -80.454903},
{"name": "Wisconsin", "lat": 43.78444, "lon": -88.787868},
{"name": "Wyoming", "lat": 43.075968, "lon": -107.290284},
{"name": "District of Columbia", "lat": 38.905985, "lon": -77.033418}
]

# @TODO: Add your function here. Example here: https://airflow.apache.org/docs/apache-airflow/stable/_modules/airflow/example_dags/example_python_operator.html
# Hint: How to fetch the weather data from OpenWeatherMap?
def my_sleeping_function(random_base):
    """This is a function that will run within the DAG execution"""
    time.sleep(random_base)

# Function to fetch current weather data from OpenWeatherMap, extract all data first
def get_all_weather():
    responses= []
    for state in US_STATES:
        # Fetch and log weather data
        lat = state["lat"]
        lon = state["lon"]
        statename = state["name"]

        url = f"https://api.openweathermap.org/data/2.5/weather?lat={lat}&lon={lon}&appid=8f8c99ae4300a41138ce3273e1f75223&units=metric"
        response = requests.get(url)
        data = response.json()
        data["state_name"] = statename
        responses.append(data)

    return responses

# Function to lightly clean and load the data to the database, in a historical raw table 
def load_to_postgres(table_name="us_states_weather_raw"):
    try:
        exectime = pd.Timestamp.now()
        responses = get_all_weather()

        # Clean and normalized data
        weather_df = pd.json_normalize([r["weather"][0] for r in responses]).add_prefix("weather_")
        df = pd.json_normalize(responses)
        df = pd.concat([df.drop(columns=["weather"]), weather_df], axis=1)
        df["dt"] = pd.to_datetime(df["dt"], unit="s")
        df["sys.sunrise"] = pd.to_datetime(df["sys.sunrise"], unit="s")
        df["sys.sunset"] = pd.to_datetime(df["sys.sunset"], unit="s")
        df["exec_time"] = exectime
        df["last_loaded"] = 1
        df = df.rename(columns={
            "coord.lon": "coord_lon",
            "coord.lat": "coord_lat",
            "main.temp": "main_temp",
            "main.feels_like": "main_feels_like",
            "main.temp_min": "main_temp_min",
            "main.temp_max": "main_temp_max",            
            "main.pressure": "main_pressure",
            "main.humidity": "main_humidity", 
            "main.sea_level": "main_sea_level",                                    
            "main.grnd_level": "main_grnd_level",
            "wind.speed": "wind_speed",
            "wind.deg": "wind_deg",
            "wind.gust": "wind_gust",
            "clouds.all": "clouds_all",
            "sys.country": "sys_country",
            "sys.sunrise": "sys_sunrise",
            "sys.sunset": "sys_sunset",
            "snow.1h": "snow_1h",
            "rain.1h": "rain_1h"        
        })

        # Get Postgres connection
        hook = PostgresHook(postgres_conn_id="postgres_default")
        engine = hook.get_sqlalchemy_engine()

        # Bulk insert the data
        df.to_sql(
            name=table_name,
            con=engine,
            if_exists="append",
            index=False,
            method="multi",     
            chunksize=1000      
        )

        print(f"Inserted {len(df)} rows into {table_name}")

    except Exception as e:
        # raise error
        raise Exception(f"Postgres load failed: {str(e)}")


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
        max_active_runs=1,
        tags=['take-home'],
) as dag:

    # Set previuos loaded data to "old" by setting last_loaded flag to 0
    t1 = PostgresOperator(
        task_id="reset_last_loaded_flag",
        sql="""
            UPDATE us_states_weather_raw SET last_loaded = 0 WHERE last_loaded = 1;
          """,
    )

    t2 = PythonOperator(
        task_id='ingest_api_data',
        python_callable=load_to_postgres
    )

    t1 >> t2