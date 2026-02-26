import asyncio
import json
import logging
import websockets
from aiokafka import AIOKafkaProducer

# Setup logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

RIS_URL = "wss://ris-live.ripe.net/v1/ws/?client=python-pipeline"
KAFKA_BROKER = "kafka:9092"
KAFKA_TOPIC = "bgp_routing_events"

# Configure your sampling window here
SAMPLE_DURATION = 10  # How many seconds to collect data
SLEEP_INTERVAL = 60   # How many seconds to sleep between collections

async def fetch_and_produce():
    """Connects to RIS Live, samples data, sends to Kafka, and sleeps."""
    # Initialize the Kafka Producer
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BROKER)
    await producer.start()
    
    try:
        while True:
            logging.info("Connecting to RIS Live to fetch a sample snapshot...")
            try:
                async with websockets.connect(RIS_URL) as websocket:
                    subscribe_msg = {"type": "ris_subscribe", "data": {}}
                    await websocket.send(json.dumps(subscribe_msg))
                    
                    # Calculate exactly when to stop collecting
                    end_time = asyncio.get_event_loop().time() + SAMPLE_DURATION
                    msg_count = 0
                    
                    while asyncio.get_event_loop().time() < end_time:
                        # wait_for prevents the script from freezing if the stream temporarily pauses
                        message = await asyncio.wait_for(websocket.recv(), timeout=5.0)
                        data = json.loads(message)
                        
                        # Serialize the JSON and fire it into the Kafka topic
                        await producer.send_and_wait(KAFKA_TOPIC, json.dumps(data).encode('utf-8'))
                        msg_count += 1
                        
                    logging.info(f"Sample complete. Sent {msg_count} routing events to Kafka.")
                    
            except asyncio.TimeoutError:
                logging.warning("No data received during the timeout window.")
            except Exception as e:
                logging.error(f"Unexpected stream error: {e}")
            
            # Disconnect and rest to save storage and processing power
            logging.info(f"Sleeping for {SLEEP_INTERVAL} seconds...")
            await asyncio.sleep(SLEEP_INTERVAL)
            
    finally:
        # Ensure Kafka shuts down cleanly if the script is stopped
        await producer.stop()

if __name__ == "__main__":
    try:
        asyncio.run(fetch_and_produce())
    except KeyboardInterrupt:
        logging.info("Shutting down the producer service.")