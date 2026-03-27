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
        schedule_interval=timedelta(days=1),
        start_date=datetime(2021, 1, 1),
        catchup=False,
        tags=['take-home'],
) as dag:

    # Final table to store the clean data.
    t1 = PostgresOperator(
        task_id="create_modeled_dataset_table",
        postgres_conn_id="postgres_connection",
        sql="""
           CREATE TABLE IF NOT EXISTS public.weather_location (
            country           VARCHAR(64),
            state             VARCHAR(128),
            city              VARCHAR(128),
            location_id       INTEGER,
            location          VARCHAR(256),
            latitude          DECIMAL(9,6),
            longitude         DECIMAL(9,6),
            weather_main      VARCHAR(50),
            weather_desc      VARCHAR(100),
            temperature       DECIMAL(6,2),
            feels_like        DECIMAL(6,2),
            temperature_min   DECIMAL(6,2),
            temperature_max   DECIMAL(6,2),
            pressure          DECIMAL(6,2),
            humidity          DECIMAL(6,2),
            sea_level         DECIMAL(6,2),
            ground_level      DECIMAL(6,2),
            visibility        BIGINT,
            wind_speed        DECIMAL(6,2),
            weather_dt        DATE,
            load_user         VARCHAR(64),
            load_dt           DATE
            );
          """,
    )

    # Delete records from the final table
    t2 = PostgresOperator(
        task_id="clean_modeled_dataset_table",
        postgres_conn_id="postgres_connection",
        sql="""
            DELETE FROM public.weather_location;
          """,
    )
    
    t3 = PostgresOperator(
        task_id="transform_raw_into_modelled",
        postgres_conn_id="postgres_connection",
        sql="""
            INSERT INTO public.weather_location  (
                country,
                state,
                city,
                location_id,
                location,
                latitude,
                longitude,
                weather_main,
                weather_desc,
                temperature,
                feels_like,
                temperature_min,
                temperature_max,
                pressure,
                humidity,
                sea_level,
                ground_level,
                visibility,
                wind_speed,
                weather_dt,
                load_user,
                load_dt
            )
            SELECT		rcw.json_data::json->'sys'->>'country' AS country,
                        UPPER(lc.state) AS state,
                        UPPER(lc.city) AS city ,				
                        rcw.location_id AS location_id,
                        UPPER(lc.location) AS location, 
                        (rcw.json_data::json->'coord'->>'lat')::DECIMAL(9,4) AS latitude,
                        (rcw.json_data::json->'coord'->>'lon')::DECIMAL(9,4) AS longitude,
                        UPPER(rcw.json_data::json->'weather'->0->>'main') AS weather,
                        UPPER(rcw.json_data::json->'weather'->0->>'description') AS weather,
                        (rcw.json_data::json->'main'->>'temp')::DECIMAL(6,2)  AS temperature,
                        (rcw.json_data::json->'main'->>'feels_like')::DECIMAL(6,2) AS feels_like,
                        (rcw.json_data::json->'main'->>'temp_min')::DECIMAL(6,2) AS temperature_min,
                        (rcw.json_data::json->'main'->>'temp_max')::DECIMAL(6,2) AS temperature_max,
                        (rcw.json_data::json->'main'->>'pressure')::DECIMAL(6,2) AS pressure,
                        (rcw.json_data::json->'main'->>'humidity')::DECIMAL(6,2) AS humidity,
                        (rcw.json_data::json->'main'->>'sea_level')::DECIMAL(6,2) AS sea_level,
                        (rcw.json_data::json->'main'->>'grnd_level')::DECIMAL(6,2) AS ground_level,
                        (rcw.json_data->>'visibility')::BIGINT AS visibility, 
                        (rcw.json_data::json->'wind'->>'speed')::DECIMAL(6,2) AS wind_speed,
                        to_timestamp((rcw.json_data->>'dt')::BIGINT)::DATE AS weather_dt,
                        rcw.load_user AS load_user,
                        rcw.load_dt AS load_dt
                            
            FROM		public.raw_current_weather  AS rcw 

            INNER JOIN	public.locations AS lc
            ON 			lc.location_id = rcw.location_id
          """,
    )
    
    t1 >> t2 >> t3