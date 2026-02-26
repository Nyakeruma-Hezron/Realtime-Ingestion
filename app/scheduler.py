import schedule
import time
import logging

# Import the main function from your transform script
from transform import process_raw_data

logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s - %(levelname)s - %(message)s')


def run_etl_job():
    logging.info(
        "⏰ Scheduler triggered: Starting Bronze-to-Silver transformation...")
    try:
        process_raw_data()
        logging.info("✅ Transformation job complete. Back to sleep.")
    except Exception as e:
        logging.error(f"❌ Job failed: {e}")


# For a portfolio, 5 minutes is perfect so you can actually watch it work in real-time.
# In production, you would change this to .hours(1)
schedule.every(5).minutes.do(run_etl_job)

if __name__ == "__main__":
    logging.info(
        "Micro-Orchestrator booted up. Waiting for the first scheduled run...")

    # Run it once immediately on startup so you don't have to wait 5 minutes
    run_etl_job()

    # The infinite loop that checks the clock
    while True:
        schedule.run_pending()
        time.sleep(1)
