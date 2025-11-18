# main.py
from fastapi import FastAPI, File, UploadFile, Form
from fastapi.responses import JSONResponse
from torchvision import models, transforms
from PIL import Image
import torch
from io import BytesIO
import requests
from elasticsearch import Elasticsearch
from dotenv import load_dotenv
import os
from pydantic import BaseModel

# Load environment variables
load_dotenv()

# Connect to Elasticsearch - this is our image database
es = Elasticsearch(
    "http://localhost:9200"
)

app = FastAPI()

# Load MobileNetV2 - our AI "eyes" for understanding images
device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
model = models.mobilenet_v2(pretrained=True)
model.classifier = torch.nn.Identity()  # type: ignore # Remove classification layer - we want features, not labels
model = model.to(device)
model.eval()  # Set to evaluation mode

# Image preprocessing - how we prepare images for the AI
transform = transforms.Compose([
    transforms.Resize((224, 224)),  # Resize to standard size
    transforms.ToTensor(),          # Convert to numbers
    transforms.Normalize(mean=[0.485, 0.456, 0.406], std=[0.229, 0.224, 0.225])  # Normalize colors
])

def get_image_tensor(image: Image.Image):
    """Convert a regular image into numbers the AI can understand"""
    image = image.convert("RGB")  # Make sure it's in color format
    return transform(image).unsqueeze(0).to(device) # type: ignore

def create_index_if_not_exists(index_name: str):
    """Create a storage space in Elasticsearch for our image vectors"""
    if not es.indices.exists(index=index_name):
        mappings = {
            "properties": {
                "model_id": {"type": "keyword"},
                "image_url": {"type": "keyword"},
                "embedding": {
                    "type": "dense_vector",
                    "dims": 1280,  # MobileNetV2 creates 1280 numbers per image
                    "index": True,
                    "similarity": "cosine"  # How we measure similarity
                },
                "uuid": {"type": "keyword"}
            }
        }
        es.indices.create(index=index_name, mappings=mappings)

def index_embedding(model_id, image_url, embedding, uuid=None):
    """Save an image's 'fingerprint' to our database"""
    index_name = "image-embeddings"
    doc = {
        "model_id": model_id,
        "image_url": image_url,
        "embedding": embedding,  # The actual fingerprint
        "uuid": uuid
    }
    doc_id = uuid if uuid else model_id
    es.index(index=index_name, id=doc_id, body=doc)

@app.on_event("startup")
async def startup_event():
    # Create the embeddings index on startup
    create_index_if_not_exists("image-embeddings")
    print("✅ Image embeddings index ready!")

# Pydantic model for JSON request from consumer
class EmbeddingRequest(BaseModel):
    model_id: str
    image_url: str
    uuid: str

@app.post("/embed-image")
async def embed_image(request: EmbeddingRequest):  # Accept JSON from consumer
    try:
        model_id = request.model_id
        image_url = request.image_url
        uuid = request.uuid
        
        # Load and process image from URL
        response = requests.get(image_url)
        response.raise_for_status()
        image = Image.open(BytesIO(response.content))

        # Convert image to tensor
        image_tensor = get_image_tensor(image)

        # Generate embedding
        with torch.no_grad():
            embedding = model(image_tensor)
            embedding = embedding.squeeze().cpu().numpy().tolist()

        # Verify embedding dimensions
        if len(embedding) != 1280:
            return JSONResponse(
                {"error": f"Embedding dimension mismatch: expected 1280, got {len(embedding)}"}, 
                status_code=400
            )

        # Save to Elasticsearch for later searching
        index_embedding(model_id, image_url, embedding, uuid)

        return JSONResponse({
            "status": "indexed",
            "model_id": model_id,
            "uuid": uuid,
            "embedding_length": len(embedding)
        })
    except requests.exceptions.RequestException as e:
        return JSONResponse({"error": f"Failed to download image: {str(e)}"}, status_code=400)
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)

@app.post("/search-image")
async def search_image(
    file: UploadFile = File(None),      # Query image as file
    url: str = Form(None),              # Query image as URL
    top_k: int = Form(5)                # How many similar images to return
):
    try:
        # Load the query image (same as embedding endpoint)
        if file:
            image = Image.open(BytesIO(await file.read()))
        elif url:
            response = requests.get(url)
            response.raise_for_status()
            image = Image.open(BytesIO(response.content))
        else:
            return JSONResponse({"error": "Provide either a file or URL."}, status_code=400)

        # Convert query image to its fingerprint
        image_tensor = get_image_tensor(image)
        with torch.no_grad():
            query_vector = model(image_tensor)
            query_vector = query_vector.squeeze().cpu().numpy().tolist()

        # Make sure our database exists
        index_name = "image-embeddings"
        if not es.indices.exists(index=index_name):
            return JSONResponse({"error": "No embeddings index found"}, status_code=404)

        # Create a KNN (K-Nearest Neighbors) search query
        knn_query = {
            "knn": {
                "field": "embedding",           # Search in the embedding field
                "query_vector": query_vector,   # Our query image's fingerprint
                "k": top_k,                     # Number of results we want
                "num_candidates": 100           # How many to consider (for speed)
            }
        }

        # Execute the search
        response = es.search(index=index_name, body=knn_query)

        # Format the results in a friendly way
        results = [
            {
                "model_id": hit["_source"]["model_id"],
                "image_url": hit["_source"]["image_url"],
                "score": hit["_score"],  # How similar it is (higher = more similar)
                "uuid": hit["_source"].get("uuid")
            }
            for hit in response["hits"]["hits"]
        ]

        return JSONResponse({"results": results})
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)
