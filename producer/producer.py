import json
import logging
import os
import time
from datetime import datetime
from kafka import KafkaProducer
import requests

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Environment configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'api_events')
API_URL = os.getenv('API_URL', 'https://jsonplaceholder.typicode.com/posts')
POLL_INTERVAL = int(os.getenv('POLL_INTERVAL', '5'))

def create_producer():
    """Create Kafka producer - CONNECTION TO KAFKA"""
    for attempt in range(10):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,  # ← Connects to Kafka
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: str(k).encode('utf-8') if k else None,
                acks='all'
            )
            logger.info(f"✅ Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
            return producer
        except Exception as e:
            logger.warning(f"Attempt {attempt + 1}/10 failed: {e}")
            if attempt < 9:
                time.sleep(5)
            else:
                raise

def fetch_api_data():
    """Fetch data from external API"""
    try:
        response = requests.get(API_URL, timeout=10)
        response.raise_for_status()
        return response.json()
    except Exception as e:
        logger.error(f"Failed to fetch API data: {e}")
        return []

def enrich_record(record, batch_id):
    """Add metadata to each record"""
    return {
        'event_id': f"{batch_id}_{record.get('id')}",
        'event_time': datetime.utcnow().isoformat(),
        'batch_id': batch_id,
        'user_id': record.get('userId'),
        'post_id': record.get('id'),
        'title': record.get('title'),
        'body': record.get('body'),
        'title_length': len(record.get('title', '')),
        'body_length': len(record.get('body', '')),
        'source': 'jsonplaceholder_api'
    }

def main():
    logger.info("🚀 Starting API to Kafka Producer...")
    
    producer = create_producer()
    batch_id = 0
    
    try:
        while True:
            batch_id += 1
            logger.info(f"\n📦 Batch {batch_id} - Fetching data from API...")
            
            records = fetch_api_data()
            if not records:
                time.sleep(POLL_INTERVAL)
                continue
            
            sent_count = 0
            for record in records:
                try:
                    enriched = enrich_record(record, batch_id)
                    key = enriched['user_id']
                    
                    # SEND TO KAFKA - This is where data enters the streaming pipeline
                    producer.send(KAFKA_TOPIC, key=key, value=enriched)
                    sent_count += 1
                    
                except Exception as e:
                    logger.error(f"Failed to send record: {e}")
            
            producer.flush()
            logger.info(f"✅ Sent {sent_count} records to Kafka topic '{KAFKA_TOPIC}'")
            time.sleep(POLL_INTERVAL)
            
    except KeyboardInterrupt:
        logger.info("\n⚠️  Shutting down...")
    finally:
        producer.close()

if __name__ == "__main__":
    main()