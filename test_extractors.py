import json
from extractors.invoice_extractor import InvoiceExtractor
from extractors.bank_statement_extractor import BankStatementExtractor

def run_tests():
    print("\n--- TESTING INVOICE EXTRACTOR ---")
    invoice = InvoiceExtractor("documents/samples/sample_invoice.json")
    invoice_result = invoice.extract()
    print(json.dumps(invoice_result, indent=2))

    print("\n--- TESTING BANK STATEMENT EXTRACTOR ---")
    bank = BankStatementExtractor("documents/samples/sample_bank_statement.csv")
    bank_result = bank.extract()
    print(json.dumps(bank_result, indent=2))
    print("\n")

if __name__ == "__main__":
    run_tests()