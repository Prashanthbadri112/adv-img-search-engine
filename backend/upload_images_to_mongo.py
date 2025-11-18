#!/usr/bin/env python3
"""
Script to upload image data to MongoDB for the image search engine
Supports multiple input formats: JSON, CSV, and individual image URLs
"""

import os
import json
import csv
import argparse
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure, DuplicateKeyError
from typing import List, Dict, Optional
import uuid as uuid_lib
from datetime import datetime, timezone
import sys
from urllib.parse import urlparse
from dotenv import load_dotenv

load_dotenv()
# Configuration
MONGO_DSN = os.getenv("MONGO_DSN", "mongodb://localhost:27017")


def get_mongo_client() -> MongoClient:
    """Create MongoDB connection with connection testing"""
    try:
        client = MongoClient(
            MONGO_DSN,
            serverSelectionTimeoutMS=5000,
            connectTimeoutMS=5000
        )
        # Test connection
        client.admin.command('ping')
        return client
    except ConnectionFailure as e:
        print(f"❌ Failed to connect to MongoDB at {MONGO_DSN}")
        print(f"Error: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"❌ Unexpected error connecting to MongoDB: {e}")
        sys.exit(1)


def is_valid_url(url: str) -> bool:
    """Validate if string is a valid URL"""
    try:
        result = urlparse(url)
        return all([result.scheme, result.netloc])
    except:
        return False


def upload_from_json(file_path: str, database: str, collection: str, skip_duplicates: bool = True) -> int:
    """
    Upload images from a JSON file
    Expected format: 
    [
        {"id": "1", "image_url": "https://...", "uuid": "optional", "metadata": {...}},
        ...
    ]
    or
    {
        "images": [...]
    }
    """
    # Validate file exists
    if not os.path.exists(file_path):
        print(f"❌ File not found: {file_path}")
        return 0
    
    client = get_mongo_client()
    db = client[database]
    coll = db[collection]
    
    try:
        with open(file_path, 'r', encoding='utf-8') as f:
            data = json.load(f)
    except json.JSONDecodeError as e:
        print(f"❌ Invalid JSON in file: {e}")
        client.close()
        return 0
    except Exception as e:
        print(f"❌ Error reading file: {e}")
        client.close()
        return 0
    
    # Handle both array and object with 'images' key
    if isinstance(data, dict) and 'images' in data:
        documents = data['images']
    elif isinstance(data, list):
        documents = data
    else:
        print("❌ JSON must be an array or object with 'images' key")
        client.close()
        return 0
    
    if not documents:
        print("⚠️  No documents found in JSON file")
        client.close()
        return 0
    
    # Process and validate documents
    valid_docs = []
    skipped = 0
    
    for idx, doc in enumerate(documents, 1):
        # Validate required fields
        if 'image_url' not in doc or not doc['image_url']:
            print(f"⚠️  Skipping document {idx}: missing image_url")
            skipped += 1
            continue
        
        # Validate URL format
        if not is_valid_url(doc['image_url']):
            print(f"⚠️  Skipping document {idx}: invalid URL format")
            skipped += 1
            continue
        
        # Add UUID if missing
        if 'uuid' not in doc or not doc['uuid']:
            doc['uuid'] = str(uuid_lib.uuid4())
        
        # Add ID if missing
        if 'id' not in doc or not doc['id']:
            doc['id'] = doc['uuid']
        
        # Add timestamp
        if 'created_at' not in doc:
            doc['created_at'] = datetime.now(timezone.utc)
        
        valid_docs.append(doc)
    
    if not valid_docs:
        print("❌ No valid documents to insert")
        client.close()
        return 0
    
    # Insert documents
    try:
        if skip_duplicates:
            # Insert one by one to handle duplicates gracefully
            inserted = 0
            duplicates = 0
            for doc in valid_docs:
                try:
                    coll.insert_one(doc)
                    inserted += 1
                except DuplicateKeyError:
                    duplicates += 1
            
            print(f"✅ Inserted {inserted} documents")
            if duplicates > 0:
                print(f"⚠️  Skipped {duplicates} duplicates")
            if skipped > 0:
                print(f"⚠️  Skipped {skipped} invalid documents")
            client.close()
            return inserted
        else:
            result = coll.insert_many(valid_docs, ordered=False)
            print(f"✅ Inserted {len(result.inserted_ids)} documents")
            if skipped > 0:
                print(f"⚠️  Skipped {skipped} invalid documents")
            client.close()
            return len(result.inserted_ids)
    except Exception as e:
        print(f"❌ Error inserting documents: {e}")
        client.close()
        return 0


def upload_from_csv(file_path: str, database: str, collection: str, skip_duplicates: bool = True) -> int:
    """
    Upload images from a CSV file
    Expected columns: id, image_url, uuid (optional), and any additional metadata columns
    """
    # Validate file exists
    if not os.path.exists(file_path):
        print(f"❌ File not found: {file_path}")
        return 0
    
    client = get_mongo_client()
    db = client[database]
    coll = db[collection]
    
    documents = []
    skipped = 0
    
    try:
        with open(file_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            
            # Check for required columns
            if 'image_url' not in reader.fieldnames: # type: ignore
                print("❌ CSV must have 'image_url' column")
                client.close()
                return 0
            
            for row_num, row in enumerate(reader, 2):  # Start at 2 (after header)
                # Skip empty rows
                if not any(row.values()):
                    continue
                
                # Validate image_url
                if not row.get('image_url') or not is_valid_url(row['image_url']):
                    print(f"⚠️  Skipping row {row_num}: invalid or missing image_url")
                    skipped += 1
                    continue
                
                # Add UUID if missing
                if 'uuid' not in row or not row['uuid']:
                    row['uuid'] = str(uuid_lib.uuid4())
                
                # Add ID if missing
                if 'id' not in row or not row['id']:
                    row['id'] = row['uuid']
                
                # Add timestamp
                if 'created_at' not in row:
                    row['created_at'] = datetime.now(timezone.utc)
                
                documents.append(row)
    
    except Exception as e:
        print(f"❌ Error reading CSV file: {e}")
        client.close()
        return 0
    
    if not documents:
        print("⚠️  No valid documents to insert")
        client.close()
        return 0
    
    # Insert documents
    try:
        if skip_duplicates:
            inserted = 0
            duplicates = 0
            for doc in documents:
                try:
                    coll.insert_one(doc)
                    inserted += 1
                except DuplicateKeyError:
                    duplicates += 1
            
            print(f"✅ Inserted {inserted} documents")
            if duplicates > 0:
                print(f"⚠️  Skipped {duplicates} duplicates")
            if skipped > 0:
                print(f"⚠️  Skipped {skipped} invalid rows")
            client.close()
            return inserted
        else:
            result = coll.insert_many(documents, ordered=False)
            print(f"✅ Inserted {len(result.inserted_ids)} documents")
            if skipped > 0:
                print(f"⚠️  Skipped {skipped} invalid rows")
            client.close()
            return len(result.inserted_ids)
    except Exception as e:
        print(f"❌ Error inserting documents: {e}")
        client.close()
        return 0


def upload_from_url_list(file_path: str, database: str, collection: str, skip_duplicates: bool = True) -> int:
    """
    Upload images from a text file with one URL per line
    Automatically generates IDs and UUIDs
    """
    # Validate file exists
    if not os.path.exists(file_path):
        print(f"❌ File not found: {file_path}")
        return 0
    
    client = get_mongo_client()
    db = client[database]
    coll = db[collection]
    
    documents = []
    skipped = 0
    
    try:
        with open(file_path, 'r', encoding='utf-8') as f:
            for idx, line in enumerate(f, 1):
                url = line.strip()
                
                # Skip empty lines
                if not url:
                    continue
                
                # Skip comments
                if url.startswith('#'):
                    continue
                
                # Validate URL
                if not is_valid_url(url):
                    print(f"⚠️  Skipping line {idx}: invalid URL format")
                    skipped += 1
                    continue
                
                doc = {
                    'id': f"img_{idx}",
                    'image_url': url,
                    'uuid': str(uuid_lib.uuid4()),
                    'created_at': datetime.now(timezone.utc)
                }
                documents.append(doc)
    except Exception as e:
        print(f"❌ Error reading file: {e}")
        client.close()
        return 0
    
    if not documents:
        print("⚠️  No valid URLs found in file")
        client.close()
        return 0
    
    # Insert documents
    try:
        if skip_duplicates:
            inserted = 0
            duplicates = 0
            for doc in documents:
                try:
                    coll.insert_one(doc)
                    inserted += 1
                except DuplicateKeyError:
                    duplicates += 1
            
            print(f"✅ Inserted {inserted} documents")
            if duplicates > 0:
                print(f"⚠️  Skipped {duplicates} duplicates")
            if skipped > 0:
                print(f"⚠️  Skipped {skipped} invalid URLs")
            client.close()
            return inserted
        else:
            result = coll.insert_many(documents, ordered=False)
            print(f"✅ Inserted {len(result.inserted_ids)} documents")
            if skipped > 0:
                print(f"⚠️  Skipped {skipped} invalid URLs")
            client.close()
            return len(result.inserted_ids)
    except Exception as e:
        print(f"❌ Error inserting documents: {e}")
        client.close()
        return 0


def upload_single_image(
    image_url: str,
    database: str,
    collection: str,
    image_id: Optional[str] = None,
    metadata: Optional[dict] = None
) -> Optional[str]:
    """
    Upload a single image to MongoDB
    Returns the UUID of the inserted document, or None on failure
    """
    # Validate URL
    if not is_valid_url(image_url):
        print(f"❌ Invalid URL format: {image_url}")
        return None
    
    client = get_mongo_client()
    db = client[database]
    coll = db[collection]
    
    uuid = str(uuid_lib.uuid4())
    
    doc = {
        'id': image_id or uuid,
        'image_url': image_url,
        'uuid': uuid,
        'created_at': datetime.now(timezone.utc)
    }
    
    if metadata:
        doc.update(metadata)
    
    try:
        result = coll.insert_one(doc)
        print(f"✅ Inserted image with UUID: {uuid}")
        client.close()
        return uuid
    except DuplicateKeyError:
        print(f"⚠️  Image already exists with ID: {doc['id']}")
        client.close()
        return None
    except Exception as e:
        print(f"❌ Error inserting image: {e}")
        client.close()
        return None


def create_sample_data(output_file: str, num_samples: int = 10):
    """
    Create a sample JSON file with dummy image URLs for testing
    Uses Lorem Picsum for random sample images
    """
    sample_data = []
    
    categories = ["nature", "technology", "food", "travel", "art", "sports"]
    
    for i in range(1, num_samples + 1):
        sample_data.append({
            "id": f"sample_{i}",
            "image_url": f"https://picsum.photos/seed/{i}/400/300",
            "title": f"Sample Image {i}",
            "description": f"This is a sample image for testing purposes",
            "category": categories[i % len(categories)],
            "tags": ["sample", "test", categories[i % len(categories)]]
        })
    
    try:
        with open(output_file, 'w', encoding='utf-8') as f:
            json.dump(sample_data, f, indent=2)
        print(f"✅ Created sample data file: {output_file}")
        print(f"📝 Generated {num_samples} sample image records")
    except Exception as e:
        print(f"❌ Error creating sample file: {e}")


def main():
    parser = argparse.ArgumentParser(
        description='Upload image data to MongoDB',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Upload from JSON file
  python upload_images_to_mongo.py --json images.json --db mydb --collection images
  
  # Upload from CSV file
  python upload_images_to_mongo.py --csv images.csv --db mydb --collection images
  
  # Upload from URL list
  python upload_images_to_mongo.py --urls urls.txt --db mydb --collection images
  
  # Upload single image
  python upload_images_to_mongo.py --url "https://example.com/image.jpg" --db mydb --collection images
  
  # Create sample data
  python upload_images_to_mongo.py --create-sample sample_images.json --samples 50
  
  # Allow duplicate entries (skip duplicate checking)
  python upload_images_to_mongo.py --json images.json --db mydb --collection images --allow-duplicates
        """
    )
    
    parser.add_argument('--json', help='JSON file with image data')
    parser.add_argument('--csv', help='CSV file with image data')
    parser.add_argument('--urls', help='Text file with one URL per line')
    parser.add_argument('--url', help='Single image URL to upload')
    parser.add_argument('--image-id', help='ID for single image upload')
    parser.add_argument('--create-sample', help='Create sample JSON data file')
    parser.add_argument('--samples', type=int, default=10, help='Number of sample images')
    parser.add_argument('--db', '--database', dest='database', default='image_search', 
                       help='MongoDB database name (default: image_search)')
    parser.add_argument('--collection', default='images', 
                       help='MongoDB collection name (default: images)')
    parser.add_argument('--allow-duplicates', action='store_true',
                       help='Allow duplicate entries (faster but may create duplicates)')
    
    args = parser.parse_args()
    
    # Create sample data
    if args.create_sample:
        create_sample_data(args.create_sample, args.samples)
        return
    
    skip_duplicates = not args.allow_duplicates
    
    # Upload from various sources
    if args.json:
        upload_from_json(args.json, args.database, args.collection, skip_duplicates)
    elif args.csv:
        upload_from_csv(args.csv, args.database, args.collection, skip_duplicates)
    elif args.urls:
        upload_from_url_list(args.urls, args.database, args.collection, skip_duplicates)
    elif args.url:
        upload_single_image(args.url, args.database, args.collection, args.image_id)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()