INSERT INTO stryker_db.hist_weather (city_id,city_name,weather_id,lon,lat,base,temp,feels_like,temp_min,temp_max,pressure,humidity,sea_level,grnd_level,visibility,wind_speed,wind_deg,wind_gust,rain_precipitation,cloudiness,dt,country_code,sunrise,sunset,timezone)
SELECT 
	CAST(payload->'id' as int) as city_id,
	CAST(payload->'name' as text) as city_name,
    CAST(weather_payload->>'id' as int) as weather_id,
    CAST(payload->'coord'->>'lon' as FLOAT) as lon,
    CAST(payload->'coord'->>'lat' as FLOAT) as lat,
    CAST(payload->'base' as text) as base,
    CAST(payload->'main'->>'temp' as FLOAT) as temp,
    CAST(payload->'main'->>'feels_like' as FLOAT) as feels_like,
    CAST(payload->'main'->>'temp_min' as FLOAT) as temp_min,
    CAST(payload->'main'->>'temp_max' as FLOAT) as temp_max,
    CAST(payload->'main'->>'pressure' as INT) as pressure,
    CAST(payload->'main'->>'humidity' as INT) as humidity,
    CAST(payload->'main'->>'sea_level' as INT) as sea_level,
    CAST(payload->'main'->>'grnd_level' as INT) as grnd_level,
    CAST(payload->'visibility' as int) as visibility,
    CAST(payload->'wind'->>'speed' as FLOAT) as wind_speed,
    CAST(payload->'wind'->>'deg' as INT) as wind_deg,
    CAST(payload->'wind'->>'gust' as FLOAT) as wind_gust,
    CAST(payload->'rain'->>'1h' as FLOAT) as rain_precipitation,
    CAST(payload->'clouds'->>'all' as FLOAT) as cloudiness,
    dt,
    CAST(payload->'sys'->>'country' as TEXT) as country_code,
    CAST(payload->'sys'->>'sunrise' as INT) as sunrise,
    CAST(payload->'sys'->>'sunset' as INT) as sunset,
    CAST(payload->'timezone' as int) as timezone
FROM
    stryker_db.raw_current_weather,
    jsonb_array_elements(payload->'weather') as weather_payload
--ON CONFLICT (dt, lat, lon) UPDATE SET 

