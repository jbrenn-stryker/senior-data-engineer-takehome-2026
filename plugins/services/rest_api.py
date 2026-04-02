import requests
from typing import Optional
import logging
import json
from datetime import datetime
from airflow.providers.postgres.operators.postgres import PostgresHook

class RestAPI:
    def __init__(self):
        pass
        
    def _get_weather_data_from_api(self,
                              lat: Optional[float] = None,
                              lon: Optional[float] = None,
                              city: Optional[str] = None,
                              mode: Optional[str] = "JSON",
                              units: Optional[str] = None,
                              lang: Optional[str] = None
    ):
    
        #Invoke data class object
        
        base_url = f"https://api.openweathermap.org/data/2.5/weather"
        
        dinamic_params = {
            "lat": lat,
            "lon": lon,
            "city": city,
            "appid": "83855599ad87e77ea039e7a97e197b49",
            "mode": mode,
            "units": units,
            "lang": lang
        }
        
        try:
            response = requests.get(url=base_url, 
                                    params=dinamic_params)
            
            response.raise_for_status()
            
            raw_data = response.json()
            
            data = {
                "id" : raw_data['id'],
                "dt" : datetime.utcfromtimestamp(raw_data['dt']),
                "payload" : json.dumps(raw_data)
            }
            
            
            logging.info(f"Status code: {response.status_code}")
            
            hook = PostgresHook(postgres_conn_id = "postgres_default")
            
            with open("dags/sql/insert_statements/raw_weather.sql","r") as sql:
                query = sql.read()
                
            hook.run(
                sql=query,
                parameters=data
            )
            
            return raw_data
            
        except requests.exceptions.HTTPError as http_error:
            logging.error(f"HTTP error occurred: {http_error}")
            logging.error(f"Response body: {response.text}")
            raise
        except ValueError as e:
            logging.error(e)
            logging.error("Error: Response was not a valid JSON")
            raise
        
        
        