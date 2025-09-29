import datetime
import logging
from airflow.decorators import dag
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from shared_functions import upsert_player_data


def retrieve_bulk_player_file(**context):
    import httpx

    local_file_path = "player_data_partial.parquet"

    http_conn_id = 'repository_raw_url'
    http_connection = BaseHook.get_connection(http_conn_id)

    file_endpoint = "bulk/player_data.parquet"

    file_url = f"{http_connection.host}{file_endpoint}"


    with httpx.Client() as client:
        response = client.get(file_url)
        response.raise_for_status()
        with open(local_file_path, "wb") as file:
            file.write(response.content)

    context['ti'].xcom_push(key='local_parquet_file_path', value=local_file_path)


def insert_update_player_data_bulk(**context):
    import pandas as pd

    local_parquet_file_path = context['ti'].xcom_pull(task_ids='bulk_file_retrieve', key='local_parquet_file_path')
    player_df = pd.read_parquet(local_parquet_file_path)
    player_json = player_df.to_json(orient="records")
    upsert_player_data(player_json)


@dag(start_date=datetime.datetime(2024, 8, 7), schedule_interval=None, catchup=False)
def bulk_player_file_load_dag():

    bulk_file_retrieve_task = PythonOperator(
        task_id='bulk_file_retrieve',
        python_callable=retrieve_bulk_player_file,
        provide_context=True,
    )

    player_sqlite_upsert_task = PythonOperator(
        task_id='player_sqlite_upsert',
        python_callable=insert_update_player_data_bulk,
        provide_context=True,
    )

    # Define the task dependencies
    bulk_file_retrieve_task >> player_sqlite_upsert_task


# instantiate the DAG
dag_instance = bulk_player_file_load_dag()