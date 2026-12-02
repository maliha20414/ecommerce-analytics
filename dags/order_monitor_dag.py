from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


# Default DAG arguments
default_args = {
    "owner": "airflow",
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}


# Function to check delayed orders in Snowflake
def check_delayed_orders():

    snowflake_hook = SnowflakeHook(
        snowflake_conn_id="snowflake_ecommerce"
    )

    result = snowflake_hook.get_first(
        """
        SELECT COUNT(*)
        FROM ECOMMERCE_DB.ANALYTICS.ORDER_STATUS
        WHERE FINAL_STATUS = 'DELAYED'
        """
    )

    if result is None:
        raise ValueError("Snowflake query returned no result.")

    delayed_count = result[0]

    print(f"Delayed orders found: {delayed_count}")

    if delayed_count > 0:
        raise ValueError(
            f"{delayed_count} delayed orders found."
        )

    print("No delayed orders found. Validation successful!")


# Define the DAG
with DAG(
    dag_id="order_monitoring_dag",
    description="Run dbt models and monitor delayed ecommerce orders",
    default_args=default_args,
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["ecommerce", "dbt", "snowflake"],
) as dag:

    # Task 1: Execute dbt models
    dbt_run = BashOperator(
        task_id="run_dbt_models",
        bash_command="""
            cd /usr/local/airflow/ecommerce_analytics &&
            dbt run
        """,
        env={
            "DBT_PROFILES_DIR": "/usr/local/airflow/include/dbt",
        },
        append_env=True,
    )

    # Task 2: Check delayed orders in Snowflake
    check_orders = PythonOperator(
        task_id="check_delayed_orders",
        python_callable=check_delayed_orders,
    )

    # Define task dependency
    dbt_run >> check_orders