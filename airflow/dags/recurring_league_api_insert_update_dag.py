import datetime
import logging
from dotenv import load_dotenv
from airflow.decorators import dag
from airflow.providers.http.operators.http import HttpOperator
from airflow.operators.python import PythonOperator
from shared_functions import upsert_league_data



# verifies the response of the api to be sure it is okay
def health_check_response(response):
    logging.info(f"Response status code: {response.status_code}")
    logging.info(f"Response bode: {response.text}")
    return response.status_code == 200 and response.json() == {
        "message": "API health check successful"
    }


# inserts league data into database 

def insert_update_league_data(**context):
    league_json = context["ti"].xcom_pull(task_ids="api_league_query")
    if league_json:
        upsert_league_data(league_json)

    else:
        logging.warning("No league data found.")


@dag(start_date=datetime.datetime(2024, 8, 7), schedule_interval="0 */12 * * *", catchup=False)
def recurring_league_api_insert_update_dag():
    

    # first check the health of the api
    api_health_check = HttpOperator(
        task_id="check_api_health_check_endpoint",
        http_conn_id="sportsworldcentral_url",
        endpoint="/",
        method="GET",
        headers={"Content-Type": "application/json"},
        response_check = health_check_response,
    )

    temp_min_last_change_date = "2024-04-01"

    api_league_query = HttpOperator(
        task_id="api_league_query",
        http_conn_id="sportsworldcentral_url",
        endpoint=f"/v0/leagues/?skip=0&limit=1000000&minimum_last_changed_date={temp_min_last_change_date}",
        method="GET",
        headers={"Content-Type": "application/json"},
    )


    league_upsert = PythonOperator(
        task_id="league_sqlite_upsert",
        python_callable=insert_update_league_data,
        provide_context=True,
    )


    api_health_check >> api_league_query >> league_upsert


dag_instance = recurring_league_api_insert_update_dag()


