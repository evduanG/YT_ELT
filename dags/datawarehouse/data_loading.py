import json
from datetime import date
import logging


logger = logging.getLogger(__name__)

def load_data():
    file_name = f"YT_data_{date.today()}.json"
    file_path = f"./data/{file_name}"

    try:
        logger.info(f"Processing file: {file_name}")

        with open(file_path, 'r', encoding='utf-8') as raw_data:
            data = json.load(raw_data)

        return data
    except FileNotFoundError:
        logger.error(f"File not found: {file_path} ")
        raise
    except json.JSONDecodeError:
        logger.error(f"Invalid JSON file: {file_path} ")
        raise 

    
        