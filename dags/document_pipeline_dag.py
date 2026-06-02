import sys
import os
import json
import psycopg2
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from confluent_kafka import Consumer

sys.path.insert(0, '/opt/airflow')

DB_CONFIG = {
    "host": "postgres",
    "database": "document_db",
    "user": "aditya",
    "password": "secret",
    "port": "5432"
}

# Task 1: Read one message form the Kafka topic

def fetch_from_kafka(**context):
    print("Connecting to Kafka...")

    config = {
        'bootstrap.servers': 'kafka:29092',
        'group.id': 'airflow_pipeline_v1',
        'auto.offset.reset': 'earliest'
    }

    consumer = Consumer(config)
    consumer.subscribe(['documents.raw'])

    msg = consumer.poll(timeout=15.0)
    consumer.close()

    if msg is None:
        print("No message in topic. Stopping")
        return None
    
    if msg.error():
        print(f"Kafka error: {msg.error()}")
        return None
    
    event = json.loads(msg.value().decode('utf-8'))
    print(f"Received event for document: {event.get('document_id')}")

    return event

# Task 2: Run the correct extractor based on document type

def run_extractor(**context):
    ti = context['ti']
    event = ti.xcom_pull(task_ids='fetch_from_kafka')

    if not event:
        print("No event received. Skipping extraction.")
        return None
    
    document_type = event.get('document_type')
    file_path = event.get('file_path')

    print(f"Running extractor for type: {document_type}")
    
    if document_type == 'invoice':
        from extractors.invoice_extractor import InvoiceExtractor
        extractor = InvoiceExtractor(file_path)
    
    elif document_type == 'bank_statement':
        from extractors.bank_statement_extractor import BankStatementExtractor
        extractor = BankStatementExtractor(file_path)
    
    else:
        print(f"Unknown document type: {document_type}. Skipping.")
        return None
    
    result = extractor.extract()
    result['document_id'] = event.get('document_id')
    result['document_type'] = document_type
    
    return result  

# Task 3: Save extracted data to PostgreSQL

def save_to_postgres(**context):
    ti = context['ti']
    result = ti.xcom_pull(task_ids='run_extractor')

    if not result or not result.get('success'):
        print("Extraction failed or no data. Skipping database save.")
        return

    document_id = result.get('document_id')
    document_type = result.get('document_type')
    data = result.get('data')

    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO documents (document_id, document_type, file_name, file_path, source, status)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT DO NOTHING;
    """, (
        document_id,
        document_type,
        result.get('file_path', '').split('/')[-1],
        result.get('file_path', ''),
        'folder_watcher',
        'processing'
    ))

    try:
        if document_type == 'invoice':
            cursor.execute("""
                INSERT INTO extracted_invoices
                    (document_id, vendor_name, invoice_number, invoice_date,
                     total_amount, tax_amount, currency)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING;
            """, (
                document_id,
                data.get('vendor_name'),
                data.get('invoice_number'),
                data.get('invoice_date'),
                data.get('total_amount'),
                data.get('tax_amount'),
                data.get('currency', 'INR')
            ))

        elif document_type == 'bank_statement':
            for txn in data.get('transactions', []):
                cursor.execute("""
                    INSERT INTO extracted_transactions
                        (document_id, transaction_date, description,
                         debit_amount, credit_amount, balance)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT DO NOTHING;
                """, (
                    document_id,
                    txn.get('date'),
                    txn.get('description'),
                    txn.get('debit_amount'),
                    txn.get('credit_amount'),
                    txn.get('balance')
                ))

        conn.commit()
        print(f" Data saved to database for document: {document_id}")
    
    except Exception as e:
        conn.rollback()
        print(f" Database error: {e}")
        raise
    
    finally:
        cursor.close()
        conn.close()

# Task 3b: Write an entry to processing_logs

def write_log(**context):
    ti = context['ti']
    result = ti.xcom_pull(task_ids='run_extractor')

    if not result:
        print("No result to log.")
        return
    
    document_id = result.get('document_id')
    success = result.get('success')
    error = result.get('error')

    status = 'SUCCESS' if success else 'ERROR'
    message = error if error else 'Extraction completed successfully.'

    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()

    try:
        cursor.execute("""
            INSERT INTO processing_logs
                (document_id, task_name, status, message)
                VALUES (%s, %s, %s, %s);
        """, (document_id, 'run_extractor', status, message))

        conn.commit()
        print(f"Log written: [{status} for document {document_id}]")

    except Exception as e:
        conn.rollback()
        print(f"Failed to write log: {e}")

    finally:
        cursor.close()
        conn.close()

# Task 4: Validate the extracted data

def validate_document(**context):
    ti = context['ti']
    result = ti.xcom_pull(task_ids='run_extractor')

    if not result or not result.get('success'):
        print("Nothing to validate.")
        return
    
    document_type = result.get('document_type')
    data = result.get('data')
    document_id = result.get('document_id')

    is_valid = True
    issues = []

    if document_type == 'invoice':
        total = data.get('total_amount') or 0
        tax = data.get('tax_amount') or 0
        vendor = data.get('vendor_name')
        inv_num = data.get('invoice_number')

        if not vendor:
            issues.append("Missing vendor name")
            is_valid = False

        if not inv_num:
            issues.append("Missing invoice number")
            is_valid = False

        if total <= 0:
            issues.append("Total amount must be greater than zero")
            is_valid = False
    
    elif document_type == 'bank_statement':
        transactions = data.get('transactions', [])
        if len(transactions) == 0:
            issues.append("Bank statemnt has no transactions")
            is_valid = False

    if is_valid:
        print(f"Document {document_id} passed validation!")
    else:
        print(f"Document {document_id} failed validation: {issues}")

# DAG DEFINITION
default_args = {
    'owner': 'aditya',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 1),
    'retries': 1
}

with DAG(
    dag_id='document_pipeline',
    default_args=default_args,
    description='End-to-end document processing pipeline',
    schedule_interval=None,
    catchup=False
) as dag:

    task_fetch = PythonOperator(
        task_id='fetch_from_kafka',
        python_callable=fetch_from_kafka
    )

    task_extract = PythonOperator(
        task_id='run_extractor',
        python_callable=run_extractor
    )

    task_save = PythonOperator(
        task_id='save_to_postgres',
        python_callable=save_to_postgres
    )

    task_log = PythonOperator(
        task_id='write_log',
        python_callable=write_log
    )

    task_validate = PythonOperator(
        task_id='validate_document',
        python_callable=validate_document
    )

    task_fetch >> task_extract >> [task_save, task_log] >> task_validate