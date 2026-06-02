import csv
from extractors.base_extractor import BaseExtractor

class BankStatementExtractor(BaseExtractor):

    def extract(self):
        if not self.file_exists():
            return self.result(
                success=False,
                error=f"File not found: {self.file_path}"
            )

        try:
            transactions = []

            with open(self.file_path, 'r') as file:
                reader = csv.DictReader(file)

                for row in reader:
                    debit = row.get('debit') if row.get('debit') != '' else None
                    credit = row.get('credit') if row.get('credit') != '' else None

                    transaction = {
                        "date": row.get('date'),
                        "description": row.get('description'),
                        "debit_amount": debit,
                        "credit_amount": credit,
                        "balance": row.get('balance')
                    }
                    transactions.append(transaction)

                print(f"Bank statement extracted: {len(transactions)} transactions found")

                return self.result(success=True, data={"transactions": transactions})
        except Exception as e:
            return self.result(success=False, error=str(e))