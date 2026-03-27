--CREATE THIS
--Pre-existing and assumed table with cities and coordinates
CREATE TABLE public.locations (
    location_id INTEGER PRIMARY KEY,
    location VARCHAR(256),
	city  VARCHAR(128),
    state VARCHAR(128),
    country VARCHAR(128),
	latitude DECIMAL(9,6),
    longitude DECIMAL(9,6)
);

--RUN THIS
INSERT INTO locations (location_id,location,city,state,country,latitude,longitude)
VALUES
(3621375, 'Tacares', 'Grecia', 'Alajuela', 'CR', 10.0302, -84.2918),
(3623287, 'La Asunción', 'Belén', 'Heredia', 'CR', 9.9798, -84.1710);


-- FINAL TABLE TO STORE THE CLEAN DATA.
CREATE TABLE IF NOT EXISTS public.weather_location (
	country           VARCHAR(64),
    state             VARCHAR(128),
    city              VARCHAR(128),
    location_id       INTEGER,
    location          VARCHAR(256),
    latitude          DECIMAL(9,6),
    longitude         DECIMAL(9,6),
    weather_main      VARCHAR(50),
    weather_desc      VARCHAR(100),
    temperature       DECIMAL(6,2),
    feels_like        DECIMAL(6,2),
    temperature_min   DECIMAL(6,2),
    temperature_max   DECIMAL(6,2),
    pressure          DECIMAL(6,2),
    humidity          DECIMAL(6,2),
    sea_level         DECIMAL(6,2),
    ground_level      DECIMAL(6,2),
    visibility        BIGINT,
    wind_speed        DECIMAL(6,2),
    weather_dt        DATE,
    load_user         VARCHAR(64),
    load_dt           DATE
);