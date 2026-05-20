from confluent_kafka import Consumer, KafkaError
import json

config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'document_processor_group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(config)

consumer.subscribe(['document_received'])

print("Consumer is awake and listening for documents...Press Ctrl+C to stop.")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"Consumer error: {msg.error()}")
                break

        raw_data = msg.value().decode('utf-8')
        json_data = json.loads(raw_data)

        print("\n--- 🎉 NEW EVENT RECEIVED ---")
        print(f"Document ID:   {json_data.get('document_id')}")
        print(f"Document Type: {json_data.get('document_type')}")
        print(f"File Location: {json_data.get('file_path')}")
        print(f"Timestamp:     {json_data.get('received_timestamp')}")
        print("-----------------------------\n")

except KeyboardInterrupt:
    print("\nStopping consumer gracefully...")
finally:
    consumer.close()