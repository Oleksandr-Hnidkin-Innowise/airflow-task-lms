from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup
from datetime import datetime
import os

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

from airflow.datasets import Dataset

PATH = '/opt/airflow/data_in/tiktok_google_play_reviews.csv'

processed_data_file = Dataset("/opt/airflow/data_in/final_processed_data")

def check_if_file_is_empty():
    if os.path.exists(PATH) and os.path.getsize(PATH) > 0:
        return 'data_processing_tasks' 
    return 'log_empty_file_error'      

def replace_func():
    spark = SparkSession.builder.master("local[*]").appName("MySparkReplace.com").getOrCreate()
    df = spark.read.options(header='True', inferSchema='True', delimiter=',').csv(PATH)
    df_cleansed = df.fillna("-")
    output_path = '/opt/airflow/data_in/replaced_data.csv'
    df_cleansed.write.mode("overwrite").options(header='True').csv(output_path)
    spark.stop()
    
    return output_path

def sort_func(**context):
    spark = SparkSession.builder.master("local[*]").appName("MySparkSort.com").getOrCreate()

    ti = context['ti']
    input_path = ti.xcom_pull(task_ids='data_processing_tasks.task_replace_all')

    df = spark.read.options(header='True', inferSchema='True', delimiter=',').csv(input_path)

    df_sorted = df.orderBy("at")

    output_path = '/opt/airflow/data_in/sorted_data.csv'
    df_sorted.write.mode("overwrite").options(header='True').csv(output_path)
    
    spark.stop()
    return output_path

def remove_func(**context):
    spark = SparkSession.builder.master("local[*]").appName("MySparkRemove.com").getOrCreate()

    ti = context['ti']
    input_path = ti.xcom_pull(task_ids='data_processing_tasks.task_sort')

    df = spark.read.options(header='True', inferSchema='True', delimiter=',').csv(input_path)

    clean_pattern = r"[^\w\s\.,!\?:\-;\(\)]"
    
    df_cleaned = df.withColumn(
        "content", 
        F.regexp_replace(F.col("content"), clean_pattern, "")
    )

    output_path = '/opt/airflow/data_in/final_processed_data'
    df_cleaned.write.mode("overwrite").options(header='True').csv(output_path)
    
    spark.stop()
    
    return output_path

with DAG(
    dag_id='airflow_data_processing_main',
    start_date=datetime(2026, 1, 1),
    schedule=None,  # Запуск вручную
    catchup=False,
    tags=['project part1']
) as dag:
    
    # fs_conn_id подключение файлов
    wait_for_file = FileSensor(
        task_id='wait_for_file_arrival',
        fs_conn_id='fs_default',
        filepath='tiktok_google_play_reviews.csv',
        poke_interval=10,  
        mode='reschedule' 
    )

    branch_task = BranchPythonOperator(
        task_id='check_file_content',
        python_callable=check_if_file_is_empty
    )

    log_empty = BashOperator(
        task_id='log_empty_file_error',
        bash_command='echo "ERROR: The file csv is empty!"'
    )

    with TaskGroup(group_id='data_processing_tasks') as data_processing_tasks:
        task_replace=PythonOperator (
            task_id='task_replace_all',
            python_callable=replace_func
        )

        task_sort = PythonOperator (
            task_id='task_sort',
            python_callable=sort_func
        )

        task_remove = PythonOperator (
            task_id='task_remove',
            python_callable=remove_func,
            outlets=[processed_data_file] #для следующего дага
        )

        task_replace >> task_sort >> task_remove

        # placeholder = BashOperator(
        #     task_id='placeholder_task',
        #     bash_command='echo "File found and has data. Ready for Spark!"'
        # )

    wait_for_file >> branch_task
    branch_task >> [log_empty, data_processing_tasks]