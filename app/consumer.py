import asyncio
import json
import logging
import io
import time
from aiokafka import AIOKafkaConsumer
from minio import Minio

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

KAFKA_BROKER = "kafka:9092"
KAFKA_TOPIC = "bgp_routing_events"
MINIO_ENDPOINT = "minio:9000"
BUCKET_NAME = "bgp-raw-data"

# Initialize MinIO Client
minio_client = Minio(
    MINIO_ENDPOINT,
    access_key="admin",
    secret_key="password123",
    secure=False
)

def ensure_bucket_exists():
    """Creates the MinIO bucket if it doesn't already exist."""
    if not minio_client.bucket_exists(BUCKET_NAME):
        minio_client.make_bucket(BUCKET_NAME)
        logging.info(f"Created MinIO bucket: {BUCKET_NAME}")

async def consume_and_store():
    ensure_bucket_exists()
    
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id="bgp_storage_group",
        auto_offset_reset="earliest"
    )
    await consumer.start()
    
    try:
        logging.info("Consumer started. Listening for Kafka messages...")
        batch = []
        
        async for msg in consumer:
            data = json.loads(msg.value.decode('utf-8'))
            batch.append(data)
            
            # Since the producer sends bursts every minute, we can save 
            # batches of 500 messages at a time to avoid creating too many tiny files.
            if len(batch) >= 500:
                file_name = f"bgp_snapshot_{int(time.time())}.json"
                json_bytes = json.dumps(batch).encode('utf-8')
                
                # Upload directly to MinIO from memory (no local file needed)
                minio_client.put_object(
                    BUCKET_NAME,
                    file_name,
                    data=io.BytesIO(json_bytes),
                    length=len(json_bytes),
                    content_type="application/json"
                )
                logging.info(f"Uploaded {file_name} containing {len(batch)} records to MinIO.")
                batch = [] # Reset the batch
                
    finally:
        await consumer.stop()

if __name__ == "__main__":
    asyncio.run(consume_and_store())