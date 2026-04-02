CREATE TABLE IF NOT EXISTS stryker_db.raw_current_weather (
  id int ,
  dt timestamp,
  payload jsonb,
  UNIQUE(id,dt)
);