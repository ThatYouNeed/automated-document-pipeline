import os

class BaseExtractor:

    def __init__(self, file_path):
        self.file_path = file_path

    def file_exists(self):
        return os.path.exists(self.file_path)
    
    def extract(self):
        raise NotImplementedError("Each extractor must implement extract()")
    
    def result(self, success, data=None, error=None):
        return {
            "success": success,
            "file_path": self.file_path,
            "data": data,
            "error": error
        }