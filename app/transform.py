import json
import io
import logging
import os
import pandas as pd
from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

AZURE_CONNECTION_STRING = os.getenv("AZURE_CONNECTION_STRING")
RAW_CONTAINER = "bgp-raw-data"
CLEAN_CONTAINER = "bgp-clean-data"

def process_raw_data():
    if not AZURE_CONNECTION_STRING:
        raise ValueError("AZURE_CONNECTION_STRING is missing.")

    blob_service_client = BlobServiceClient.from_connection_string(AZURE_CONNECTION_STRING)
    raw_container_client = blob_service_client.get_container_client(RAW_CONTAINER)
    clean_container_client = blob_service_client.get_container_client(CLEAN_CONTAINER)

    blob_list = raw_container_client.list_blobs()
    
    found_files = False
    for blob in blob_list:
        found_files = True
        file_name = blob.name
        logging.info(f"Processing {file_name} from Azure...")
        
        blob_client = raw_container_client.get_blob_client(file_name)
        download_stream = blob_client.download_blob()
        raw_data = json.loads(download_stream.readall().decode('utf-8'))
        
        flattened_records = []
        for msg in raw_data:
            if msg.get("type") == "ris_message" and "data" in msg:
                data = msg["data"]
                prefixes = data.get("announcements", [])
                as_path = data.get("path", [])
                
                for prefix in prefixes:
                    for ip in prefix.get("prefixes", []):
                        flattened_records.append({
                            "timestamp": data.get("timestamp"),
                            "peer_address": data.get("peer"),
                            "ip_prefix": ip,
                            "as_path": str(as_path),
                            "origin_as": str(as_path[-1]) if as_path else None
                        })
        
        if not flattened_records:
            continue
            
        df = pd.DataFrame(flattened_records)
        parquet_buffer = io.BytesIO()
        df.to_parquet(parquet_buffer, index=False, engine='pyarrow')
        parquet_buffer.seek(0)
        
        clean_file_name = file_name.replace('.json', '.parquet')
        clean_blob_client = clean_container_client.get_blob_client(clean_file_name)
        clean_blob_client.upload_blob(parquet_buffer.getvalue(), overwrite=True)
        
        logging.info(f"Saved {clean_file_name} to Azure {CLEAN_CONTAINER}")
        
        # Optional: Delete the raw file from Azure after processing
        # blob_client.delete_blob()

    if not found_files:
        logging.info("No raw data found in Azure to process.")

if __name__ == "__main__":
    process_raw_data()