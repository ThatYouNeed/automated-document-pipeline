import os
import time
import uuid
import json
from datetime import datetime
from confluent_kafka import Producer

INCOMING_FOLDER = "documents/incoming"
PROCESSED_FOLDER = "documents/processed"
CHECK_INTERVAL = 5

KAFKA_CONFIG = {
    'bootstrap.servers': 'localhost:9092'
}

KAFKA_TOPIC = 'documents.raw'

def delivery_report(err, msg):
    if err is not None:
        print(f"Kafka delivery failed: {err}")
    else:
        print(f"Event published to Kafka topic: {msg.topic()}")

def detect_document_type(filename):
    filename_lower = filename.lower()

    if "invoice" in filename_lower:
        return "invoice"
    elif "bank" in filename_lower or "statement" in filename_lower:
        return "bank_statement"
    else:
        return "unknown"
    
def process_file(filename):
    incoming_path = os.path.join(INCOMING_FOLDER, filename)
    processed_path = os.path.join(PROCESSED_FOLDER, filename)

    document_id = str(uuid.uuid4())
    document_type = detect_document_type(filename)
    received_timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    event = {
        "document_id": document_id,
        "document_type": document_type,
        "file_name": filename,
        "file_path": processed_path,
        "source": "folder_watcher",
        "received_timestamp": received_timestamp
    }

    print("\n" + "="*55)
    print("NEW DOCUMENT DETECTED")
    print("="*55)
    print(json.dumps(event, indent=2))
    print("="*55)

    producer = Producer(KAFKA_CONFIG)
    producer.produce(KAFKA_TOPIC, value=json.dumps(event), callback=delivery_report)
    producer.flush()

    os.rename(incoming_path, processed_path)
    print(f"File moved to: {processed_path}\n")

    return event

def start_watching():
    print(f"Watcher started. Monitoring: {INCOMING_FOLDER}/")
    print(f"Checking every {CHECK_INTERVAL} seconds...")
    print(f"Press Ctrl+C to stop.\n")

    while True:
        files = os.listdir(INCOMING_FOLDER)

        files = [f for f in files if not f.startswith(".")
                 and os.path.isfile(os.path.join(INCOMING_FOLDER, f))]
        
        if files:
            print(f"Found {len(files)} new file(s). Processing...")
            for filename in files:
                process_file(filename)
        else:
            print(f"[{datetime.now().strftime('%H:%M:%S')}] No new files. Waiting...")

        time.sleep(CHECK_INTERVAL)

if __name__ == "__main__":
    try:
        start_watching()
    except KeyboardInterrupt:
        print("\nWatcher stopped. Goodbye!")