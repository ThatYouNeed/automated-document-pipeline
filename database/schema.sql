-- Table 1: Document Packages

CREATE TABLE IF NOT EXISTS document_packages (
    package_id VARCHAR(100) PRIMARY KEY,
    source VARCHAR(50) NOT NULL,
    received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    status VARCHAR(20) DEFAULT 'pending',
    total_documents INTEGER DEFAULT 0
);

-- Table 2: Individual Documents

CREATE TABLE IF NOT EXISTS documents (
    document_id VARCHAR(100) PRIMARY KEY,
    package_id VARCHAR(100) REFERENCES document_packages(package_id),
    document_type VARCHAR(50) NOT NULL,
    file_name VARCHAR(225) NOT NULL,
    file_path TEXT NOT NULL,
    source VARCHAR(50),
    status VARCHAR(20) DEFAULT 'received',
    received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    processed_at TIMESTAMP
);

-- Table 3: Extracted Invoice Data

CREATE TABLE IF NOT EXISTS extracted_invoices (
    id SERIAL PRIMARY KEY,
    document_id VARCHAR(100) REFERENCES documents(document_id),
    vendor_name VARCHAR(255),
    invoice_number VARCHAR(100),
    invoice_date DATE,
    total_amount NUMERIC(12, 2),
    tax_amount NUMERIC(12, 2),
    currency VARCHAR(10) DEFAULT 'INR',
    extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    is_valid BOOLEAN DEFAULT FALSE
);

-- Table 4: Extracted Bank Statement Transactions

CREATE TABLE IF NOT EXISTS extracted_transactions (
    id SERIAL PRIMARY KEY,
    document_id VARCHAR(100) REFERENCES documents(document_id),
    transaction_date DATE,
    description TEXT,
    debit_amount NUMERIC(12, 2),
    credit_amount NUMERIC(12, 2),
    balance NUMERIC(12, 2),
    extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

--Table 5: Processing Logs

CREATE TABLE IF NOT EXISTS processing_logs (
    id SERIAL PRIMARY KEY,
    document_id VARCHAR(100) REFERENCES documents(document_id),
    task_name VARCHAR(100) NOT NULL,
    status VARCHAR(20) NOT NULL,
    message TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);