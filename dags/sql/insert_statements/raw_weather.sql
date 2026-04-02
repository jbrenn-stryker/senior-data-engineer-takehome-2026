Insert into stryker_db.raw_current_weather(
  id,
  dt,
  payload
)
VALUES(
%(id)s, %(dt)s, %(payload)s
)
ON CONFLICT (id,dt) DO NOTHING