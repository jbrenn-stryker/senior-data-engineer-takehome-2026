import requests
import logging
from airflow.models import Variable

class WeatherClient:
    def __init__(self):
        # Retrieve API Key from Airflow Variables UI
        self.api_key = Variable.get("openweather_api_key")
        self.base_url = "https://api.openweathermap.org/data/2.5/weather"

    def get_current_weather(self, city: str) -> dict:
        params = {"q": city, "appid": self.api_key}
        logging.info(f"Requesting weather for {city}...")
        
        response = requests.get(self.base_url, params=params)
        response.raise_for_status() # Raise exception for 4XX/5XX errors
        return response.json()