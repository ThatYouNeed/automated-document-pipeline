import json
from extractors.base_extractor import BaseExtractor

class InvoiceExtractor(BaseExtractor):

    def extract(self):
        if not self.file_exists():
            return self.result(
                success=False,
                error=f"File not found: {self.file_path}"
            )
        
        try:
            with open(self.file_path, 'r') as file:
                data = json.load(file)

            extracted = {
                "vendor_name": data.get("vendor_name"),
                "invoice_number": data.get("invoice_number"),
                "invoice_date":   data.get("invoice_date"),
                "total_amount":   data.get("total_amount"),
                "tax_amount":     data.get("tax_amount"),
                "currency":       data.get("currency", "INR"),
                "line_items":     data.get("line_items", [])
            }

            print(f"Invoice extracted: {extracted['invoice_number']} from {extracted['vendor_name']}")

            return self.result(success=True, data=extracted)
        except Exception as e:
            return self.result(success=False, error=str(e))