import asyncio
import json
import logging
import io
import time
import os
from aiokafka import AIOKafkaConsumer
from azure.storage.blob import BlobServiceClient
from dotenv import load_dotenv

# Load variables from the .env file
load_dotenv()

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

KAFKA_BROKER = "kafka:9092"
KAFKA_TOPIC = "bgp_routing_events"

# Securely fetch the connection string
AZURE_CONNECTION_STRING = os.getenv("AZURE_CONNECTION_STRING")
if not AZURE_CONNECTION_STRING:
    raise ValueError("FATAL ERROR: AZURE_CONNECTION_STRING is missing from the environment.")

RAW_CONTAINER = "bgp-raw-data"
blob_service_client = BlobServiceClient.from_connection_string(AZURE_CONNECTION_STRING)

async def consume_and_store():
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id="azure_storage_group",
        auto_offset_reset="earliest"
    )
    await consumer.start()
    
    try:
        logging.info("Consumer started. Listening for Kafka messages...")
        batch = []
        
        async for msg in consumer:
            data = json.loads(msg.value.decode('utf-8'))
            batch.append(data)
            
            if len(batch) >= 500:
                file_name = f"bgp_snapshot_{int(time.time())}.json"
                json_bytes = json.dumps(batch).encode('utf-8')
                
                blob_client = blob_service_client.get_blob_client(container=RAW_CONTAINER, blob=file_name)
                blob_client.upload_blob(json_bytes, overwrite=True)
                
                logging.info(f"Uploaded {file_name} containing {len(batch)} records to Azure.")
                batch = []
                
    except Exception as e:
        logging.error(f"Error in consumer: {e}")
    finally:
        await consumer.stop()

if __name__ == "__main__":
    asyncio.run(consume_and_store())