CREATE TABLE IF NOT EXISTS us_states_weather_raw (
    base                VARCHAR(100),
    visibility          BIGINT,
    dt                  TIMESTAMPTZ,
    timezone            INTEGER,
    id                  BIGINT,
    name                VARCHAR(100),
    cod                 BIGINT,
    state_name	        VARCHAR(100),
    coord_lon           DOUBLE PRECISION,
    coord_lat           DOUBLE PRECISION,
    main_temp           DOUBLE PRECISION,       
    main_feels_like     DOUBLE PRECISION,
    main_temp_min       DOUBLE PRECISION,
    main_temp_max       DOUBLE PRECISION,
    main_pressure       INTEGER,
    main_humidity       INTEGER,
    main_sea_level      INTEGER,
    main_grnd_level     INTEGER,
    wind_speed          DOUBLE PRECISION,
    wind_deg            INTEGER,
    wind_gust           DOUBLE PRECISION,
    clouds_all          INTEGER,
    sys_country         VARCHAR(100),
    sys_sunrise         TIMESTAMPTZ,
    sys_sunset          TIMESTAMPTZ,
    snow_1h             DOUBLE PRECISION,
    rain_1h             DOUBLE PRECISION,
    weather_id          INTEGER,
    weather_main        VARCHAR(100),
    weather_description VARCHAR(255),
    weather_icon        VARCHAR(100),
    exec_time           TIMESTAMPTZ,
    last_loaded         INTEGER
);

CREATE TABLE IF NOT EXISTS us_states_weather_history (    
    id                  BIGINT NOT NULL,
    data_time           TIMESTAMPTZ NOT NULL,
    state_name	        VARCHAR(100),
    lon                 DOUBLE PRECISION,    --coord.lon
    lat                 DOUBLE PRECISION,    --coord.lat
    city_name           VARCHAR(100),
    temperature         DOUBLE PRECISION,    --main.temp
    feels_like          DOUBLE PRECISION,
    temp_min            DOUBLE PRECISION,    --main.temp_min
    temp_max            DOUBLE PRECISION,    --main.temp_max
    pressure            INTEGER,             --main.pressure
    humidity            INTEGER,             --main.humidity
    wind_speed          DOUBLE PRECISION,    --wind.speed
    wind_deg            INTEGER,             --wind.deg
    wind_gust           DOUBLE PRECISION,
    snow                DOUBLE PRECISION,    --snow.1h
    rain                DOUBLE PRECISION,    --rain.1h
    timezone            INTEGER,
    clouds              INTEGER,             --clouds.all
    weather_description VARCHAR(255),
    exec_time           TIMESTAMPTZ,

    CONSTRAINT unique_weather UNIQUE (id, data_time)
);