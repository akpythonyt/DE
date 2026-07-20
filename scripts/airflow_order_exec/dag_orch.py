from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime
import os


PROJECT_HOME = os.environ.get(
    "PROJECT_HOME",
    "/Users/arun/Desktop/DE"
)


with DAG(
    dag_id="data_ingestion_pipeline",
    start_date=datetime(2026, 7, 20),
    schedule="@daily",
    catchup=False
) as dag:

    ingestion_task = BashOperator(
        task_id="run_ingestion",
        bash_command=f"""
        cd {PROJECT_HOME}
        python3 scripts/data_ingestion/fileingestion_raw.py
        """
    )


    transformation_task = BashOperator(
        task_id="run_transformation",
        bash_command=f"""
        cd {PROJECT_HOME}
        python3 scripts/data_transformation/file_transformation_cleansed.py
        """
    )

    # loading_task = BashOperator(
    #     task_id="run_loading",
    #     bash_command=f"""
    #     cd {PROJECT_HOME}
    #     python3 scripts/data_loading/file_loading.py
    #     """
    # )

    loading_task = BashOperator(
    task_id="run_loading",
    bash_command=f"""
    export PYTHONPATH={PROJECT_HOME}:$PYTHONPATH
    export METADATA_PATH={PROJECT_HOME}/metadata/configtables/meta_data_table
    export CLEANSED_PATH={PROJECT_HOME}/cleansed

    cd {PROJECT_HOME}

    python3 scripts/data_loading/file_loading.py
    """
)


    # Dependency
    ingestion_task >> transformation_task >> loading_task
