from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

def print_hello():
    print("Hello Aditya! Airflow is running this Python task successfully!")

def print_goodbye():
    print("Goodbye! Task sequence completed perfectly.")

default_args = {
    'owner': 'aditya',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1)
}

with DAG(
    dag_id='my_first_pipeline',
    default_args=default_args,
    description='A simple test DAG for learning',
    schedule_interval=None,
    catchup=False
) as dag:
    
    task_one = PythonOperator(
        task_id='say_hello_task',
        python_callable=print_hello
    )

    task_two = PythonOperator(
        task_id='say_goodbye_task',
        python_callable=print_goodbye
    )

    task_one >> task_two