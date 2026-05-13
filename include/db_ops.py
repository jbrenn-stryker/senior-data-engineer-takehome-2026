from datetime import datetime, timedelta
import json
import logging
import random
from airflow.providers.postgres.hooks.postgres import PostgresHook

class PostgresManager:
    """
    Handles all interactions with the PostgreSQL database.
    Ensures data persistence across Bronze, Silver, and Gold layers.
    """
    def __init__(self):
        # Using the standard 'postgres_default' connection defined in Airflow
        self.hook = PostgresHook(postgres_conn_id='postgres_default')

    def save_to_bronze(self, data_list: list):
        """
        Inserts raw JSON data from the API into the bronze layer.
        Args:
            data_list (list): A list of dictionaries containing weather information.
        """
        # validate input type and content
        if not data_list or not isinstance(data_list, list):
            logging.warning("Ingestion process skipped: input is empty or not a list.")
            return
        # Prepare the SQL statement for JSONB insertion
        sql = "INSERT INTO weather_bronze (raw_content) VALUES (%s);"
        
        try:
            # Preparing the batch payload. Each record is wrapped in a tuple 
            # to match the Postgres 'INSERT' multi-row syntax.
            rows = [(json.dumps(record),) for record in data_list]
            
            # One row per city
            self.hook.insert_rows(
                table='weather_bronze',
                rows=rows,
                target_fields=['raw_content']
            )
            # Extracting names for logging purposes
            city_names = [record.get('name', 'Unknown') for record in data_list]
            logging.info(
                f"Bronze Layer Ingestion Successful: {len(data_list)} records "
                f"persisted for cities: {', '.join(city_names)}"
            )

        except Exception as e:
            logging.error(f"Critical failure during Bronze batch ingestion: {str(e)}")
            raise
