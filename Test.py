from airflow.providers.postgres.hooks.postgres import PostgresHook

def get_locations():
    hook = PostgresHook(postgres_conn_id="postgres_default")

    df_locations = hook.get_pandas_df("""
        SELECT *
        FROM locations
        WHERE country = 'CR';
    """)

    print(df_locations.head())
    return df_locations.to_dict(orient="records")