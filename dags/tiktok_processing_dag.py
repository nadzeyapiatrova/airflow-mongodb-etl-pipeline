import os
from datetime import datetime
import pandas as pd

from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.decorators import task
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.edgemodifier import Label

from config import (
    RAW_FILE_PATH,
    STEP1_FILE_PATH,
    STEP2_FILE_PATH,
    PROCESSED_FILE_PATH,
    PROCESSED_DATASET,
)

CLEAN_TEXT_PATTERN = r"[^a-zA-Zа-яА-ЯёЁ\s.,!?;:'\"()-]"

with DAG(
    dag_id="process_data_tiktok",
    start_date=datetime(2026, 1, 1),
    schedule="@once",
    catchup=False,
) as dag:

    wait_for_file = FileSensor(
        task_id="wait_for_file",
        fs_conn_id="fs_default",
        filepath=RAW_FILE_PATH,
        poke_interval=10,
        timeout=300,
        mode="reschedule",
    )

    log_empty = BashOperator(
        task_id="log_empty_file",
        bash_command='echo "File is empty!"',
    )

    with TaskGroup(group_id="data_processing_group") as processing_group:

        @task(task_id="replace_nulls")
        def replace_null() -> str:
            df = pd.read_csv(RAW_FILE_PATH)
            df = df.fillna("-")
            df.to_csv(STEP1_FILE_PATH, index=False)
            return STEP1_FILE_PATH

        @task(task_id="sort_data")
        def sort_data(input_path: str) -> str:
            df = pd.read_csv(input_path, keep_default_na=False)
            df["created_date"] = pd.to_datetime(df["at"], errors="coerce")
            df = df.sort_values(by="created_date", ascending=True)
            df.to_csv(STEP2_FILE_PATH, index=False)
            return STEP2_FILE_PATH

        @task(task_id="remove_characters", outlets=[PROCESSED_DATASET])
        def remove_characters(input_path: str) -> str:
            df = pd.read_csv(input_path, keep_default_na=False)
            cleaned = (
                df["content"]
                .astype(str)
                .str.replace(CLEAN_TEXT_PATTERN, "", regex=True)
                .str.strip()
            )
            df["content"] = cleaned.replace("", "-")
            df.to_csv(PROCESSED_FILE_PATH, index=False)
            return PROCESSED_FILE_PATH

        @task(task_id="cleanup_temp_files")
        def cleanup_temp_files(_: str) -> None:
            for temp_path in (STEP1_FILE_PATH, STEP2_FILE_PATH):
                if os.path.exists(temp_path):
                    os.remove(temp_path)

        s1 = replace_null()
        s2 = sort_data(s1)
        s3 = remove_characters(s2)
        cleanup_temp_files(s3)

    @task.branch(task_id="check_if_file_empty")
    def check_file_empty() -> str:
        try:
            sample_df = pd.read_csv(RAW_FILE_PATH, nrows=1)
        except pd.errors.EmptyDataError:
            return log_empty.task_id

        if sample_df.empty:
            return log_empty.task_id

        return s1.operator.task_id

    branch_task = check_file_empty()

    wait_for_file >> branch_task
    branch_task >> Label("File is empty") >> log_empty
    branch_task >> Label("File has data") >> processing_group
    