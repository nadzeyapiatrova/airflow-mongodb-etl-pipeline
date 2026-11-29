from airflow import Dataset

RAW_FILE_PATH = "/opt/airflow/data/tiktok_google_play_reviews.csv"
STEP1_FILE_PATH = "/opt/airflow/data/step1_no_nulls.csv"
STEP2_FILE_PATH = "/opt/airflow/data/step2_sorted.csv"
PROCESSED_FILE_PATH = "/opt/airflow/data/processed_tiktok_reviews.csv"

PROCESSED_DATASET = Dataset(f"file://{PROCESSED_FILE_PATH}")