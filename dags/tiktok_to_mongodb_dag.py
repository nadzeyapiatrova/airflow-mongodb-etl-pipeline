from datetime import datetime
import pandas as pd
from pymongo import UpdateOne

from airflow import DAG
from airflow.decorators import task
from airflow.providers.mongo.hooks.mongo import MongoHook

PROCESSED_FILE_PATH = "/opt/airflow/data/processed_tiktok_reviews.csv"
from config import PROCESSED_FILE_PATH, PROCESSED_DATASET

MONGO_CONN_ID = "mongo_default"
MONGO_DB = "tiktok_db"
MONGO_COLLECTION = "tiktok_reviews"
BATCH_SIZE = 50000

with DAG(
    dag_id="load_tiktok_to_mongodb",
    start_date=datetime(2026, 1, 1),
    schedule=[PROCESSED_DATASET],
    catchup=False,
) as dag:

    @task(task_id="load_to_mongo")
    def type_casting():
        df = pd.read_csv(PROCESSED_FILE_PATH, keep_default_na=False)
        df["created_date"] = pd.to_datetime(df["created_date"], errors="coerce")
        df["created_date"] = df["created_date"].astype(object).where(df["created_date"].notna(), None)
        
        str_cols = df.select_dtypes(include=["object", "string"]).columns.difference(["created_date"])
        df[str_cols] = df[str_cols].replace("", "-").fillna("-")

        hook = MongoHook(mongo_conn_id=MONGO_CONN_ID)
        collection = hook.get_collection(mongo_collection=MONGO_COLLECTION, mongo_db=MONGO_DB)

        total_rows = len(df)
        for start in range(0, total_rows, BATCH_SIZE):
            batch = df.iloc[start : start + BATCH_SIZE].to_dict(orient="records")
            operations = [
                UpdateOne({"reviewId": doc["reviewId"]}, {"$set": doc}, upsert=True)
                for doc in batch
            ]
            if operations:
                collection.bulk_write(operations, ordered=False)
            print(f"Upserted {start + len(batch)} / {total_rows} records")

    load_to_mongodb()
    