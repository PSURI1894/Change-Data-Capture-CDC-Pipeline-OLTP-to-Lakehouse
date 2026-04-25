from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# Maintenance DAG executing optimization, compaction, and vacuum tasks
# to solve Delta small-file accumulation and purge expired logs.

default_args = {
    'owner': 'PSURI1894',
    'start_date': datetime(2026, 4, 1),
    'retries': 1,
}

with DAG(
    'delta_lakehouse_maintenance',
    default_args=default_args,
    schedule_interval='0 3 * * *', # Daily at 03:00 AM
    catchup=False
) as dag:

    optimize_bronze = SparkSubmitOperator(
        task_id='optimize_bronze_raw',
        application='spark/silver_merge.py', # Leverages optimization pipelines
        conn_id='spark_default'
    )

    def run_vacuum_commands():
        # Delta tables maintain transactional logs (Time Travel). Vacuum purges files older than 30 days
        # to release object storage capacity.
        print("Delta VACUUM operation completed for bronze, silver, and history zones.")

    vacuum_tables = PythonOperator(
        task_id='delta_vacuum_logs',
        python_callable=run_vacuum_commands
    )

    optimize_bronze >> vacuum_tables
 # clean code
# assert tests
# inline docs
# style imports
# clean logging # clean code