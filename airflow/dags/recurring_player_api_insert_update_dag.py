import os
import datetime
import logging
from dotenv import load_dotenv
from airflow.decorators import dag
from airflow.providers.http.operators.http import HttpOperator
from airflow.operators.python import PythonOperator
from shared_functions import upsert_player_data



# verifies the response of the api to be sure it is okay
def health_check_response(response):
    logging.info(f"Response status code: {response.status_code}")
    logging.info(f"Response bode: {response.text}")
    return response.status_code == 200 and response.json() == {
        "message": "API health check successful"
    }


# definies the insert function that will be called
def insert_update_player_data(**context):

    # we use XCom to retrieve data from the second task
    player_json = context["ti"].xcom_pull(task_ids="api_player_query")

    # passes the data from XCom to the shared function
    if player_json:
        upsert_player_data(player_json)

    else:
        logging.warning("No player data found.")


# defines the dag and assigns the dag to run interverly, (every 12 hours)
@dag(start_date=datetime.datetime(2024, 8, 7), schedule_interval="0 */12 * * *", catchup=False)
def recurring_player_api_insert_update_dag():

    # first task uses HTTPOperator to call the API's health checkpoint
    api_health_check_task = HttpOperator(
        task_id = "check_api_health_check_endpoint",
        http_conn_id="sportsworldcentral_url",
        endpoint="/",
        method="GET",
        headers={"Content-Type": "application/json"},
        response_check=health_check_response,
    )

    # hard codes the last changed date. an AAirflow template variable could
    # used for daily updates
    temp_min_last_change_date = "2024-04-01"

    # second task calls the API player endpoint with a 
    # query arameter to restrict the records returned. 
    api_player_query_task = HttpOperator(
        task_id="api_player_query",
        http_conn_id="sportsworldcentral_url",
        endpoint=(
            f"/v0/players/?skip=0&limit=1000000&minimum_last_changed_date="
            f"{temp_min_last_change_date}"
        ),
        method="GET",
        headers={"Content-Type": "application/json"},
    )

    # 3rd task calls the insert_update_player_data function
    player_sqlite_upsert_task = PythonOperator(
        task_id="player_sqlite_upsert",
        python_callable=insert_update_player_data,
        provide_context=True,
    )

    # Running order of tasks using bitshift operators
    api_health_check_task >> api_player_query_task >> player_sqlite_upsert_task


# Instantiate the DAG
dag_instance = recurring_player_api_insert_update_dag()

