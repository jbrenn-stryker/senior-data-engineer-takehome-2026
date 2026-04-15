Time Spent
To be honest, I had no prior experience using Docker, Airflow, and PostgreSQL. It took me some time to research and build enough understanding to complete this exercise. 
Estimated times:
  * 5–6 hours watching videos and tutorials on these tools
  * Around 3 hours troubleshooting and fixing environment issues
  * About 5 hours developing the solution and adapting the code to run properly within the environment.

Assumptions
1. dt represents last time data for the specific city data update. 
2. id represents the city id and it is a unique identifier.  
3. Both raw and processed datasets should retain historical records
4. No need to generate a unique identifier for final dataset records.  

Tradeoffs & Design Decisions
1. Without having to many requirements I opted for a simpler design by selecting just a subset of variables to include in the final dataset. 
2. Without additional context on downstream usage or specific requirements, a single table was created as the processed data layer. 
3. I chose to include a PostgreSQL initialization script to handle table creation instead of embedding schema setup and existence checks directly in the DAG, which would otherwise run on every execution
4. The process is designed to load API responses into the raw table on every run, using a “last loaded” flag (set to 1) so the transformer step can identify and process only the most recently ingested data. At the start of the fetcher DAG execution, this flag from the previous run is reset to 0. The field is stored as an integer to allow for future extension of additional states. 


Next Steps / Improvements
1. I would improve the data modeling by further normalization, splitting repetitive elements into separate related tables, and enriching the dataset with additional descriptive fields from the OpenWeather documentation. 
2. Regarding the pipeline design, I would introduce a dedicated transformation step within the Airflow DAG to clearly separate extraction, transformation, and loading responsibilities. 
3. I would externalize the list of cities into a configurable CSV file to make it easier to maintain and update without modifying the code.. 
4. I would implement a proper schema evolution strategy to manage changes in the database structure in a controlled way
5. I would enhance the handling of the 'weather' field by fully processing all elements in the array instead of only selecting the first one, ensuring no data is lost during ingestion.


Instructions to the Evaluator
The solution refers a couple env variables:
AIRFLOW_UID=
OPENWEATHER_API_KEY=


Use of Public Resources
As previously stated, I had not workign experience with Docker, Airflow and Postgres. To get a light understanding on this tools I used watched the following videos and used some resources. 
* https://www.baeldung.com/sql/postgresql-upsert-merge-insert
* https://www.youtube.com/watch?v=4bPvd2qI-PM
* https://www.youtube.com/watch?v=w9Ke-BMettc
* https://openweathermap.org/current?collection=current_forecast
* https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html
* https://airflow.apache.org/docs/apache-airflow-providers-postgres/stable/connections/postgres.html
* https://developers.google.com/public-data/docs/canonical/states_csv?hl=es-419
* 
