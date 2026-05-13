import logging
from airflow.providers.postgres.hooks.postgres import PostgresHook

class WeatherTransformer:
    """
    Handles data transformations across the Medallion architecture.
    """
    def __init__(self):
        self.hook = PostgresHook(postgres_conn_id='postgres_default')

    def transform_bronze_to_silver(self):
        """Extracts JSON from Bronze and cleans it for Silver."""
        logging.info("Transforming Bronze to Silver...")
        sql = """
            INSERT INTO weather_silver (city_name, temp_celsius, humidity, weather_main, measured_at)
            SELECT 
                raw_content->>'name' as city_name,
                (CAST(raw_content->'main'->>'temp' AS NUMERIC) - 273.15) as temp_celsius,
                CAST(raw_content->'main'->>'humidity' AS INTEGER) as humidity,
                raw_content->'weather'->0->>'main' as weather_main,
                TO_TIMESTAMP(CAST(raw_content->>'dt' AS BIGINT)) as measured_at
            FROM weather_bronze
            ON CONFLICT (city_name, measured_at) DO NOTHING;
        """
        self.hook.run(sql)

    def transform_silver_to_gold(self):
        """Aggregates Silver data into Gold summaries."""
        logging.info("Transforming Silver to Gold...")
        sql = """
            INSERT INTO weather_gold (city_name, report_date, avg_temp_celsius, max_temp_celsius, min_temp_celsius)
            SELECT 
                city_name,
                DATE(measured_at) as report_date,
                ROUND(AVG(temp_celsius), 2) as avg_temp_celsius,
                MAX(temp_celsius) as max_temp_celsius,
                MIN(temp_celsius) as min_temp_celsius
            FROM weather_silver
            GROUP BY 1, 2
            ON CONFLICT (city_name, report_date) DO UPDATE SET
                avg_temp_celsius = EXCLUDED.avg_temp_celsius;
        """
        self.hook.run(sql)