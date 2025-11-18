# batch_processor.py
import os
import argparse
import json
from pymongo import MongoClient
import redis
from typing import Dict, Optional
import uuid as uuid_lib
from dotenv import load_dotenv

load_dotenv()

# Configuration - these should be loaded from environment variables
MONGO_DSN = os.getenv("MONGO_DSN", "mongodb://localhost:27017")
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD", "")
EMBEDDING_QUEUE_NAME = os.getenv("EMBEDDING_QUEUE_NAME", "image_embedding_queue")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "1000"))


def get_redis_client():
    """Create a reusable Redis connection"""
    try:
        client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            password=REDIS_PASSWORD if REDIS_PASSWORD else None,
            decode_responses=True,
            socket_connect_timeout=5
        )
        # Test connection
        client.ping()
        return client
    except redis.ConnectionError as e:
        print(f"❌ Failed to connect to Redis at {REDIS_HOST}:{REDIS_PORT}")
        print(f"Error: {e}")
        import sys
        sys.exit(1)


def queue_document_for_processing(
    doc: Dict,
    id_field: str,
    image_url_field: str,
    uuid_field: str,
    redis_client: redis.Redis
) -> bool:
    """
    Takes a database document and queues it for embedding processing
    Returns True if successful, False if something went wrong
    """
    try:
        # Extract the important information from the document
        doc_id = doc.get(id_field)
        image_url = doc.get(image_url_field)
        uuid = doc.get(uuid_field)
        
        # Skip if we don't have the essential info
        if not doc_id or not image_url:
            return False
        
        # Generate a unique ID if one wasn't provided
        if not uuid:
            uuid = str(uuid_lib.uuid4())
        
        # Package the job data
        job_data = {
            "model_id": str(doc_id),
            "image_url": image_url,
            "uuid": uuid
        }
        
        # Add to Redis queue for processing
        redis_client.rpush(EMBEDDING_QUEUE_NAME, json.dumps(job_data))
        return True
    except Exception as e:
        print(f"Error queuing document: {e}")
        return False
    

def process_collection_in_batches(
    database: str,
    collection: str,
    id_field: str,
    image_url_field: str,
    uuid_field: str,
    filter_conditions: Optional[dict] = None,
    batch_size: int = BATCH_SIZE
):
    """
    Reads images from MongoDB and queues them for embedding processing
    Processes in batches to avoid overwhelming the system
    """
    # Connect to MongoDB and Redis once
    mongo_client = MongoClient(MONGO_DSN)
    redis_client = get_redis_client()
    
    try:
        db = mongo_client[database]
        mongo_collection = db[collection]
        
        # Apply any filters (like "only published products")
        query = filter_conditions or {}
        total_docs = mongo_collection.count_documents(query)
        print(f"📝 Processing {total_docs} documents from {database}.{collection}")
        
        # Keep track of our progress
        queued = 0
        skipped = 0
        
        # Process in batches to avoid memory issues
        cursor = mongo_collection.find(query).batch_size(batch_size)
        batch = []
        
        for doc in cursor:
            batch.append(doc)
            
            if len(batch) >= batch_size:
                for doc_item in batch:
                    if queue_document_for_processing(
                        doc_item, id_field, image_url_field, uuid_field, redis_client
                    ):
                        queued += 1
                    else:
                        skipped += 1
                print(f"Progress: Queued {queued}, Skipped {skipped} of {total_docs}")
                batch = []
        
        # Process remaining documents in the last batch
        if batch:
            for doc_item in batch:
                if queue_document_for_processing(
                    doc_item, id_field, image_url_field, uuid_field, redis_client
                ):
                    queued += 1
                else:
                    skipped += 1
            print(f"Progress: Queued {queued}, Skipped {skipped} of {total_docs}")
        
        print(f"✅ Completed! Queued: {queued}, Skipped: {skipped}")
    
    finally:
        mongo_client.close()
        redis_client.close()


def main():
    """
    Command-line interface for the batch processor
    Makes it easy to customize for different databases and collections
    """
    parser = argparse.ArgumentParser(description='Queue images for embedding from MongoDB')
    parser.add_argument('--database', required=True, help='MongoDB database name')
    parser.add_argument('--collection', required=True, help='MongoDB collection name')
    parser.add_argument('--id-field', default='id', help='Document ID field name')
    parser.add_argument('--image-url-field', default='image_url', help='Image URL field name')
    parser.add_argument('--uuid-field', default='uuid', help='UUID field name')
    parser.add_argument('--filter', default='{}', help='MongoDB query filter as JSON')
    parser.add_argument('--batch-size', type=int, default=BATCH_SIZE, help='Batch size')
    args = parser.parse_args()
    
    # Parse any filter conditions from JSON
    try:
        filter_conditions = json.loads(args.filter) if args.filter != '{}' else {}
    except json.JSONDecodeError as e:
        print(f"❌ Error parsing filter JSON: {e}")
        return
    
    # Start the processing
    process_collection_in_batches(
        database=args.database,
        collection=args.collection,
        id_field=args.id_field,
        image_url_field=args.image_url_field,
        uuid_field=args.uuid_field,
        filter_conditions=filter_conditions,
        batch_size=args.batch_size
    )


if __name__ == "__main__":
    main()