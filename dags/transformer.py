from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
}

with DAG(
    'transformer',
    default_args={'owner': 'airflow', 'retries': 1},
    description='Medallion transformation',
    schedule_interval=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['transformation', 'silver', 'gold']
) as dag:

    # t0: I am ensuring the required tables exist before processing
    t0 = PostgresOperator(
        task_id='setup_target_schemas',
        postgres_conn_id='postgres_default',
        sql="""
            CREATE TABLE IF NOT EXISTS weather_silver (
                city_name VARCHAR(255),
                temp_celsius NUMERIC,
                feels_like_celsius NUMERIC,
                pressure INTEGER,
                humidity INTEGER,
                wind_speed NUMERIC,
                weather_main VARCHAR(50),    
                measured_at TIMESTAMP
            );

            CREATE TABLE IF NOT EXISTS weather_gold (
                city_name VARCHAR(255),
                report_date DATE,
                avg_temp_celsius NUMERIC,
                max_wind_speed NUMERIC,
                avg_humidity NUMERIC,   
                data_points_count INTEGER,
                PRIMARY KEY (city_name, report_date)
            );
        """
    )

    # t1: I am transforming raw JSON from Bronze to the relational Silver layer
    t1 = PostgresOperator(
        task_id='transform_silver_layer',
        postgres_conn_id='postgres_default',
        sql="""
            TRUNCATE TABLE weather_silver;
            INSERT INTO weather_silver
            SELECT 
                raw_content->>'name',
                ROUND((CAST(raw_content->'main'->>'temp' AS NUMERIC) - 273.15), 2),
                ROUND((CAST(raw_content->'main'->>'feels_like' AS NUMERIC) - 273.15), 2),
                CAST(raw_content->'main'->>'pressure' AS INTEGER),
                CAST(raw_content->'main'->>'humidity' AS INTEGER),
                CAST(raw_content->'wind'->>'speed' AS NUMERIC),
                raw_content->'weather'->0->>'main',
                TO_TIMESTAMP(CAST(raw_content->>'dt' AS BIGINT))
            FROM weather_bronze
            -- Senior Guardrail: Ensure we only process valid records
            WHERE raw_content->>'name' IS NOT NULL;
        """
    )

    # t2: I am generating the daily business metrics for the Gold layer
    t2 = PostgresOperator(
        task_id='generate_gold_metrics',
        postgres_conn_id='postgres_default',
        sql="""
            TRUNCATE TABLE weather_gold;
            INSERT INTO weather_gold
            SELECT 
                city_name,
                DATE(measured_at),
                ROUND(AVG(temp_celsius), 2),
                MAX(wind_speed),
                ROUND(AVG(humidity), 2),
                COUNT(*)
            FROM weather_silver
            GROUP BY 1, 2;
        """
    )

    # Defining the full execution flow
    t0 >> t1 >> t2