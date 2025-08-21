import os

from datetime import datetime

from airflow import DAG

from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from ingest_data_local import ingest_callable


AIRFLOW_HOME = os.environ.get("AIRFLOW_HOME", "/opt/airflow/")


PG_HOST = os.getenv('PG_HOST')
PG_USER = os.getenv('PG_USER')
PG_PASSWORD = os.getenv('PG_PASSWORD')
PG_PORT = os.getenv('PG_PORT')
PG_DATABASE = os.getenv('PG_DATABASE')


local_workflow = DAG(
    "LocalIngestionDag",
    schedule="0 6 10 * *", 
    start_date=datetime(2021, 1, 1)
)

output_csv = "yellow_tripdata_{{ ds[:4] }}-{{ ds[5:7] }}.csv"
path_to_local_home = os.environ.get("AIRFLOW_HOME", "/opt/airflow/")
dataset_url = f"https://nyctaxi201911.s3.ap-southeast-2.amazonaws.com/{output_csv}"

with local_workflow:
    wget_task = BashOperator(
        task_id='wget',
        bash_command=(
            f"curl -sSL {dataset_url} > {path_to_local_home}/{output_csv}"
        )
    )

    ingest_task = PythonOperator(
        task_id="ingest",
        python_callable=ingest_callable,
        op_kwargs=dict(
            user=PG_USER,
            password=PG_PASSWORD,
            host=PG_HOST,
            port=PG_PORT,
            db=PG_DATABASE,
            table_name=output_csv,
            csv_file=f"{path_to_local_home}/{output_csv}"
        ),
    )

    wget_task >> ingest_task

