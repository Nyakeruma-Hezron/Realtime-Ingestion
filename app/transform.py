import json
import io
import logging
import pandas as pd
from minio import Minio

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

MINIO_ENDPOINT = "localhost:9000" # Running locally now, outside of Docker
SOURCE_BUCKET = "bgp-raw-data"
DEST_BUCKET = "bgp-clean-data"

# Initialize MinIO Client
minio_client = Minio(
    MINIO_ENDPOINT,
    access_key="admin",
    secret_key="password123",
    secure=False
)

def ensure_bucket_exists(bucket_name):
    if not minio_client.bucket_exists(bucket_name):
        minio_client.make_bucket(bucket_name)
        logging.info(f"Created MinIO bucket: {bucket_name}")

def process_raw_data():
    ensure_bucket_exists(DEST_BUCKET)
    
    # Get a list of raw JSON files waiting in the bucket
    objects = list(minio_client.list_objects(SOURCE_BUCKET))
    if not objects:
        logging.info("No raw data found to process.")
        return

    for obj in objects:
        file_name = obj.object_name
        logging.info(f"Processing {file_name}...")
        
        # Download and read the JSON file
        response = minio_client.get_object(SOURCE_BUCKET, file_name)
        raw_data = json.loads(response.read().decode('utf-8'))
        response.close()
        response.release_conn()
        
        # Flatten the data to extract the core BGP routing intelligence
        flattened_records = []
        for msg in raw_data:
            # We only want actual routing update messages
            if msg.get("type") == "ris_message" and "data" in msg:
                data = msg["data"]
                
                # BGP announcements can contain multiple IP prefixes
                prefixes = data.get("announcements", [])
                as_path = data.get("path", [])
                
                for prefix in prefixes:
                    for ip in prefix.get("prefixes", []):
                        flattened_records.append({
                            "timestamp": data.get("timestamp"),
                            "peer_address": data.get("peer"),
                            "ip_prefix": ip,
                            "as_path": str(as_path), # Convert path array to string for easy querying
                            "origin_as": str(as_path[-1]) if as_path else None
                        })
        
        if not flattened_records:
            logging.warning(f"No usable routing data in {file_name}. Skipping.")
            continue
            
        # Convert to a structured Pandas DataFrame
        df = pd.DataFrame(flattened_records)
        
        # Convert the DataFrame to a compressed Parquet file in memory
        parquet_buffer = io.BytesIO()
        df.to_parquet(parquet_buffer, index=False, engine='pyarrow')
        parquet_buffer.seek(0)
        
        # Create a new file name and upload to the clean bucket
        clean_file_name = file_name.replace('.json', '.parquet')
        minio_client.put_object(
            DEST_BUCKET,
            clean_file_name,
            data=parquet_buffer,
            length=parquet_buffer.getbuffer().nbytes,
            content_type="application/octet-stream"
        )
        
        logging.info(f"Successfully transformed and saved {clean_file_name} to {DEST_BUCKET}")
        
        # Optional: Delete the raw JSON file to save space after successful processing
        # minio_client.remove_object(SOURCE_BUCKET, file_name)

if __name__ == "__main__":
    process_raw_data()