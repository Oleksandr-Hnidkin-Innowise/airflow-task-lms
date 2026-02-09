from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.datasets import Dataset
from datetime import datetime
from pyspark.sql import SparkSession
from pymongo import MongoClient

PATH = '/opt/airflow/data_in/final_processed_data'

processed_data_file = Dataset(PATH)

def load_to_mongo():
    spark = SparkSession.builder.master("local[*]").appName("MySparkLoadToMongo.com").getOrCreate()
    df = spark.read.options(header='True', inferSchema='True', delimiter=',').csv(PATH)

    client = MongoClient("mongodb://admin:password@host.docker.internal:27017/")
    db = client["airflow_db"]
    collection = db["processed_data"]

    collection.delete_many({}) # Очистка старых данных

    data_to_insert = [row.asDict() for row in df.collect()] # Перенос данных из Spark в Python-список словарей
    
    if data_to_insert:
        collection.insert_many(data_to_insert)
        print(f"Successfully uploaded {len(data_to_insert)} rows to MongoDB!")
    
    spark.stop()
    client.close()

with DAG (
    dag_id='airflow_data_processing_final',
    start_date=datetime(2026, 1, 1),
    schedule=[processed_data_file],  # Запуск после обновления
    catchup=False,
    tags=['project part2']
) as dag:
    
    task_load = PythonOperator(
        task_id='task_load',
        python_callable=load_to_mongo
    )
