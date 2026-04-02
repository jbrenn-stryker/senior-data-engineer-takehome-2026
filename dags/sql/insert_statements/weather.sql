

INSERT INTO stryker_db.weather (id,main,description,icon)
SELECT 
    CAST(weather_payload->>'id' as int) as id,
    CAST(weather_payload->>'main' as text) as main,
    CAST(weather_payload->>'description' as text) as description,
    CAST(weather_payload->>'icon' as text) as icon
FROM
    stryker_db.raw_current_weather,
    jsonb_array_elements(payload->'weather') as weather_payload
group by 
	1,2,3,4
ON CONFLICT (id) DO NOTHING