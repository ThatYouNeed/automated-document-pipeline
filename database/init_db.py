import os
import psycopg2

DB_CONFIG = {
    "host": "localhost",
    "database": "document_db",
    "user": "aditya",
    "password": "secret",
    "port": "5432"
}

def initialize_database():
    current_dir = os.path.dirname(os.path.abspath(__file__))
    schema_path = os.path.join(current_dir, 'schema.sql')

    print(f"Reading schema from: {schema_path}")

    with open(schema_path, 'r') as file:
        schema_sql = file.read()

    print("Connecting to PostgreSQL...")

    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()

    try:
        print("Executing schema...")
        cursor.execute(schema_sql)

        conn.commit()
        print("Database successfully initialized with 5 tables!")

    except Exception as e:
        print(f"Error initializing database: {e}")
        conn.rollback()

    finally:
        cursor.close()
        conn.close()

if __name__ == "__main__":
    initialize_database()