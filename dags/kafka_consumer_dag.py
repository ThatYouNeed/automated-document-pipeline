from datetime import datetime
import json
import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator
from confluent_kafka import Consumer, KafkaError

# Task 1: Reading data form Kafka

def fetch_document_from_kafka(**context):
    print("Airflow worker connecting to Kafka...")

    config = {
        'bootstrap.servers': 'kafka:29092',
        'group.id': 'airflow_document_process_v3',
        'auto.offset.reset': 'earliest'
    }

    consumer = Consumer(config)
    consumer.subscribe(['document_received'])
    msg = consumer.poll(10.0)

    if msg is None or msg.error():
        print("Mailbox empty or error occured.")
        consumer.close()
        return None
    
    raw_data = msg.value().decode('utf-8')
    json_data = json.loads(raw_data)
    consumer.close()

    print(f"CAUGHT DOCUMENT: {json_data.get('document_id')}")

    return json_data

#Task 2: Saving data to Postgres

def save_to_postgres(**context):
    ti = context['ti']
    document_data = ti.xcom_pull(task_ids='fetch_document_metadata')

    if not document_data:
        print("No data received from previous talk. Skipping database save.")
        return
    
    print(f"Saving {document_data['document_id']} to Postgres...")

    conn = psycopg2.connect(
        host="postgres",
        database="document_db",
        user="aditya",
        password="secret",
        port="5432"
    )
    cursor = conn.cursor()

    create_table_query = """
    CREATE TABLE IF NOT EXISTS processed_documents(
        id SERIAL PRIMARY KEY,
        document_id VARCHAR(100),
        document_type VARCHAR(100),
        file_path TEXT,
        processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """

    cursor.execute(create_table_query)

    insert_query = """
    INSERT INTO processed_documents (document_id, document_type, file_path)
    VALUES (%s, %s, %s);
    """

    cursor.execute(insert_query, (
        document_data['document_id'],
        document_data['document_type'],
        document_data['file_path']
    ))

    conn.commit()
    cursor.close()
    conn.close()

    print("Document successfully saved to the permanent database!")

# Airflow Roadmap

default_args = {
    'owner': 'aditya',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 1),
    'retries': 0
}

with DAG(
    dag_id='end_to_end_pipeline',
    default_args=default_args,
    description='Read from Kafka and save to Postgres',
    schedule_interval=None,
    catchup=False,
)as dag:
    
    read_kafka_task = PythonOperator(
        task_id='fetch_document_metadata',
        python_callable=fetch_document_from_kafka
    )

    save_db_task = PythonOperator(
        task_id='save_to_database',
        python_callable=save_to_postgres
    )

    read_kafka_task >> save_db_task