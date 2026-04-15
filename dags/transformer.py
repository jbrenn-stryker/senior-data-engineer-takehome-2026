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

    # Upsert to update if id+data_time exist and insert if it is a new wweather update from source
    t1 = PostgresOperator(
        task_id="update_final_historical_table",
        sql="""
            INSERT INTO us_states_weather_history (
                id,
                data_time,
                state_name,
                lon,
                lat,
                city_name,
                temperature,
                feels_like,
                temp_min,
                temp_max,
                pressure,
                humidity,
                wind_speed,
                wind_deg,
                wind_gust,
                snow,
                rain,
                timezone,
                clouds,
                weather_description,
                exec_time
            )
            SELECT
                id,
                dt AS data_time,
                state_name,
                coord_lon AS lon,
                coord_lat AS lat,
                name AS city_name,
                main_temp,
                main_feels_like,
                main_temp_min,
                main_temp_max,
                main_pressure,
                main_humidity,
                wind_speed,
                wind_deg,
                wind_gust,
                snow_1h,
                rain_1h,
                timezone,
                clouds_all,
                weather_description,
                exec_time
            FROM us_states_weather_raw
            WHERE last_loaded = 1
            ON CONFLICT (id, data_time)
            DO UPDATE SET
                state_name = EXCLUDED.state_name,
                lon = EXCLUDED.lon,
                lat = EXCLUDED.lat,
                city_name = EXCLUDED.city_name,
                temperature = EXCLUDED.temperature,
                feels_like = EXCLUDED.feels_like,
                temp_min = EXCLUDED.temp_min,
                temp_max = EXCLUDED.temp_max,
                pressure = EXCLUDED.pressure,
                humidity = EXCLUDED.humidity,
                wind_speed = EXCLUDED.wind_speed,
                wind_deg = EXCLUDED.wind_deg,
                wind_gust = EXCLUDED.wind_gust,
                snow = EXCLUDED.snow,
                rain = EXCLUDED.rain,
                timezone = EXCLUDED.timezone,
                clouds = EXCLUDED.clouds,
                weather_description = EXCLUDED.weather_description,
                exec_time = EXCLUDED.exec_time;
          """,
    )

    t1 