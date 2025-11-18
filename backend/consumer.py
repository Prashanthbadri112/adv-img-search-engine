#!/usr/bin/env python3
"""
Consumer service that processes image embedding jobs from Redis queue
Handles batching, deduplication, and error recovery
"""

import redis
import json
import time
import requests
from elasticsearch import Elasticsearch
import os
from typing import Optional, Tuple
import sys
from dotenv import load_dotenv

load_dotenv()

# Configuration
EMBEDDING_QUEUE_NAME = os.getenv("EMBEDDING_QUEUE_NAME", "image_embedding_queue")
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", "")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))  # Reduced from 1000 for better responsiveness
EMBEDDING_SERVICE_URL = os.getenv("EMBEDDING_SERVICE_URL", "http://localhost:8000/embed-image")

# Elasticsearch configuration
ES_HOSTS = os.getenv("ES_HOSTS", "http://localhost:9200")
ES_USERNAME = os.getenv("ES_USERNAME", "")
ES_PASSWORD = os.getenv("ES_PASSWORD", "")
ES_INDEX = os.getenv("ES_INDEX", "image-embeddings")


def get_redis_client() -> redis.Redis:
    """Create a connection to Redis with proper configuration"""
    try:
        client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            password=REDIS_PASSWORD if REDIS_PASSWORD else None,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_keepalive=True
        )
        # Test connection
        client.ping()
        return client
    except redis.ConnectionError as e:
        print(f"❌ Failed to connect to Redis at {REDIS_HOST}:{REDIS_PORT}")
        print(f"Error: {e}")
        sys.exit(1)


def get_elasticsearch_client() -> Elasticsearch:
    """Create a reusable Elasticsearch connection with authentication"""
    try:
        # Parse hosts
        hosts = [host.strip() for host in ES_HOSTS.split(",")]
        
        # Build configuration
        es_config = {
            "hosts": hosts,
            "verify_certs": False,
            "request_timeout": 30
        }
        
        # Add authentication if provided
        if ES_USERNAME and ES_PASSWORD:
            es_config["basic_auth"] = (ES_USERNAME, ES_PASSWORD)
        
        es = Elasticsearch(**es_config)
        
        # Test connection
        if not es.ping():
            raise ConnectionError("Elasticsearch ping failed")
        
        return es
    
    except Exception as e:
        print(f"❌ Failed to connect to Elasticsearch at {ES_HOSTS}")
        print(f"Error: {e}")
        sys.exit(1)


def is_image_embedded(uuid: str, es_client: Elasticsearch) -> bool:
    """
    Check if an image is already embedded to avoid duplicate work
    This saves time and resources
    """
    try:
        return es_client.exists(index=ES_INDEX, id=uuid) # type: ignore
    except Exception as e:
        print(f"⚠️  Warning: Could not check if image {uuid} exists: {e}")
        # Return False to attempt processing rather than skipping
        return False


def process_job(job_data: dict, es_client: Elasticsearch) -> bool:
    """
    Process a single embedding job by calling our FastAPI server
    Returns True if successful, False otherwise
    """
    try:
        # Validate job data
        uuid = job_data.get("uuid")
        if not uuid:
            print("❌ Error: Job missing 'uuid' field")
            return False
        
        image_url = job_data.get("image_url")
        if not image_url:
            print(f"❌ Error: Job {uuid} missing 'image_url' field")
            return False
        
        # Skip if we've already processed this image
        if is_image_embedded(uuid, es_client):
            print(f"⏭️  Already embedded: {uuid}")
            return True
        
        # Call our embedding service to process the image
        response = requests.post(
            EMBEDDING_SERVICE_URL,
            json=job_data,  # Use json= instead of data= for proper Content-Type
            timeout=30
        )
        
        if response.status_code == 200:
            print(f"✅ Embedded: {uuid}")
            return True
        elif response.status_code == 409:
            # Already exists (duplicate)
            print(f"⏭️  Already exists: {uuid}")
            return True
        else:
            error_msg = response.text[:200] if response.text else "No error message"
            print(f"❌ Failed: {uuid} - Status {response.status_code}: {error_msg}")
            return False
    
    except requests.exceptions.Timeout:
        print(f"⏱️  Timeout processing {job_data.get('uuid', 'unknown')}")
        return False
    except requests.exceptions.ConnectionError as e:
        print(f"🔌 Connection error processing {job_data.get('uuid', 'unknown')}: {e}")
        return False
    except requests.exceptions.RequestException as e:
        print(f"❌ Request error processing {job_data.get('uuid', 'unknown')}: {e}")
        return False
    except KeyError as e:
        print(f"❌ Missing required field in job data: {e}")
        return False
    except Exception as e:
        print(f"❌ Unexpected error processing {job_data.get('uuid', 'unknown')}: {e}")
        return False


def process_queue(queue_name: str = EMBEDDING_QUEUE_NAME, sleep_time: float = 1.0):
    """
    Main consumer loop - continuously processes jobs from the queue
    This is the heart of our batch processing system
    """
    # Initialize connections
    redis_client = get_redis_client()
    es_client = get_elasticsearch_client()
    
    print("=" * 60)
    print("🚀 Image Embedding Consumer Started")
    print("=" * 60)
    print(f"📋 Queue: {queue_name}")
    print(f"📡 Embedding Service: {EMBEDDING_SERVICE_URL}")
    print(f"🔍 Elasticsearch: {ES_HOSTS}")
    print(f"📦 Batch Size: {BATCH_SIZE}")
    print(f"⏱️  Sleep Between Batches: {sleep_time}s")
    print("=" * 60)
    
    jobs_processed = 0
    jobs_successful = 0
    jobs_failed = 0
    batch_jobs = []
    
    try:
        while True:
            # Collect a batch of jobs to process
            while len(batch_jobs) < BATCH_SIZE:
                # Block for 1 second waiting for a job
                job_data_tuple = redis_client.blpop(queue_name, timeout=1) # type: ignore
                
                if not job_data_tuple:
                    if batch_jobs:
                        # We have some jobs, process them
                        break
                    else:
                        # No jobs in queue, wait a bit
                        print("⏳ No jobs available, waiting...")
                        time.sleep(3)
                        continue
                
                # Parse the job data
                try:
                    # job_data_tuple is (queue_name, job_json_string)
                    job_json = job_data_tuple[1] # type: ignore
                    job = json.loads(job_json)
                    batch_jobs.append(job)
                except json.JSONDecodeError as e:
                    print(f"❌ Invalid JSON in queue: {e}")
                    jobs_failed += 1
                    continue
            
            # Process the collected batch
            if batch_jobs:
                print(f"\n{'='*60}")
                print(f"🔄 Processing batch of {len(batch_jobs)} jobs...")
                print(f"{'='*60}")
                
                batch_success = 0
                batch_fail = 0
                
                for job in batch_jobs:
                    if process_job(job, es_client):
                        jobs_successful += 1
                        batch_success += 1
                    else:
                        jobs_failed += 1
                        batch_fail += 1
                    
                    jobs_processed += 1
                
                # Clear batch
                batch_jobs = []
                
                # Print statistics
                print(f"\n{'='*60}")
                print(f"📊 Batch Complete: ✅ {batch_success} | ❌ {batch_fail}")
                print(f"📈 Total Stats: ✅ {jobs_successful} | ❌ {jobs_failed} | 📝 {jobs_processed}")
                success_rate = (jobs_successful / jobs_processed * 100) if jobs_processed > 0 else 0
                print(f"📉 Success Rate: {success_rate:.1f}%")
                print(f"{'='*60}\n")
                
                # Brief pause between batches to avoid overwhelming the system
                if sleep_time > 0:
                    time.sleep(sleep_time)
    
    except KeyboardInterrupt:
        print(f"\n{'='*60}")
        print("🛑 Shutting down gracefully...")
        print(f"{'='*60}")
        print(f"📊 Final Stats:")
        print(f"   ✅ Successful: {jobs_successful}")
        print(f"   ❌ Failed: {jobs_failed}")
        print(f"   📝 Total Processed: {jobs_processed}")
        if jobs_processed > 0:
            success_rate = (jobs_successful / jobs_processed * 100)
            print(f"   📉 Success Rate: {success_rate:.1f}%")
        print(f"{'='*60}")
    
    except Exception as e:
        print(f"\n❌ Fatal error in consumer: {e}")
        raise
    
    finally:
        # Clean up connections
        try:
            redis_client.close()
            print("🔌 Redis connection closed")
        except:
            pass
        
        try:
            es_client.close()
            print("🔌 Elasticsearch connection closed")
        except:
            pass


def check_queue_status(queue_name: str = EMBEDDING_QUEUE_NAME):
    """Utility function to check how many jobs are in the queue"""
    redis_client = get_redis_client()
    try:
        queue_length = redis_client.llen(queue_name)
        print(f"📋 Queue '{queue_name}' has {queue_length} jobs waiting")
        return queue_length
    finally:
        redis_client.close()


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(
        description='Process image embedding queue',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Start consumer with default settings
  python consumer.py
  
  # Use custom queue and sleep time
  python consumer.py --queue my_queue --sleep 0.5
  
  # Check queue status without processing
  python consumer.py --status
        """
    )
    
    parser.add_argument(
        '--queue',
        default=EMBEDDING_QUEUE_NAME,
        help=f'Queue name (default: {EMBEDDING_QUEUE_NAME})'
    )
    parser.add_argument(
        '--sleep',
        type=float,
        default=1.0,
        help='Sleep time between batches in seconds (default: 1.0)'
    )
    parser.add_argument(
        '--status',
        action='store_true',
        help='Check queue status and exit'
    )
    
    args = parser.parse_args()
    
    if args.status:
        check_queue_status(args.queue)
    else:
        process_queue(args.queue, args.sleep)