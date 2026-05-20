import json
from confluent_kafka import Producer

config = {
    'bootstrap.servers': 'localhost:9092'
}

producer = Producer(config)

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message sent to topic: {msg.topic()}")

mock_document_event = {
    "document_id": "DOC-12345",
    "document_type": "Invoice",
    "file_path": "/path/to/mock_invoice.pdf",
    "received_timestamp": "2026-05-18 16:00:00"
}

print("Firing up the transmission to Kafka...")

producer.produce(
    topic='document_received',
    value=json.dumps(mock_document_event),
    callback=delivery_report
)

producer.flush()