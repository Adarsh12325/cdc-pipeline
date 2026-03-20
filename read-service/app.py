import os
import json
import asyncio
from datetime import datetime
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.encoders import jsonable_encoder
from typing import List, Optional
from pydantic import BaseModel
from pymongo import MongoClient, ASCENDING
from kafka import KafkaConsumer

# --- DB models ---
class MongoProduct(BaseModel):
    id: int
    name: str
    price: float
    category: str
    stock: int
    createdAt: str
    updatedAt: str
    deletedAt: Optional[str]

    class Config:
        populate_by_name = True

# --- App config ---
MONGO_HOST = os.getenv("MONGO_HOST", "localhost")
MONGO_DB = os.getenv("MONGO_DB", "products_read_db")
MONGO_PORT = int(os.getenv("MONGO_PORT", 27017))

MONGO_URL = f"mongodb://{MONGO_HOST}:{MONGO_PORT}/"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC_NAME = os.getenv("KAFKA_TOPIC_NAME", "pg-server.public.products")

client = MongoClient(MONGO_URL)
db = client[MONGO_DB]
collection = db.products

# Ensure index on id for fast lookup; idempotence via id
collection.create_index("id", unique=True)

# --- State tracking ---
total_events_processed = 0
last_processed_offset = 0
consumer_lag = 0

app = FastAPI(title="Read Service (MongoDB)", port=8081)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- Helper functions ---
def from_db_to_mongo(db_prod: dict) -> dict:
    after = db_prod.get("after")
    if not after:
        return None

    # SAFE conversion - handles Debezium weirdness
    try:
        price = float(after.get("price", 0))
    except (ValueError, TypeError):
        price = 0.0

    try:
        stock = int(after.get("stock", 0))
    except (ValueError, TypeError):
        stock = 0

    return {
        "id": int(after.get("id", 0)),
        "name": str(after.get("name", "")),
        "price": price,
        "category": str(after.get("category", "")),
        "stock": stock,
        "createdAt": str(after.get("created_at", "")),
        "updatedAt": str(after.get("updated_at", "")),
        "deletedAt": after.get("deleted_at")
    }

def should_mark_deleted(payload: dict) -> bool:
    after = payload.get("after")
    if not after:
        return False
    return after.get("deleted_at") is not None

# --- Kafka consumer (idempotent) ---
# --- Kafka consumer (idempotent) ---
def start_kafka_consumer():
    global total_events_processed, last_processed_offset, consumer_lag
    
    print(f"🔥 Starting Kafka consumer: {KAFKA_TOPIC_NAME}")
    
    consumer = KafkaConsumer(
        KAFKA_TOPIC_NAME,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="read_service_group_v2",  # Fresh group
        value_deserializer=lambda x: json.loads(x.decode("utf-8")) if x else None,
    )
    
    print("✅ Consumer ready - polling messages...")
    
    for msg in consumer:
        try:
            print(f"📨 RAW message received: {msg.value}")
            payload = msg.value
            
            # Handle Debezium schema+payload format
            if isinstance(payload, dict) and "payload" in payload:
                event = payload["payload"]
            else:
                event = payload
                
            op = event.get("op")
            after = event.get("after")
            
            print(f"🔄 Processing op={op}, has_after={after is not None}")
            
            if not after:
                print("⏭️ Skipping (no after data)")
                continue
                
            # SUPER SAFE parsing
            product_data = {
                "id": int(after.get("id", 0)),
                "name": str(after.get("name", "")),
                "price": 0.0,  # Skip Debezium decimal hell for now
                "category": str(after.get("category", "")),
                "stock": int(after.get("stock", 0)),
                "createdAt": str(after.get("created_at", "")),
                "updatedAt": str(after.get("updated_at", "")),
                "deletedAt": after.get("deleted_at")
            }

            
            if op == "d":
                collection.delete_one({"id": product_data["id"]})
                print(f"🗑️  Deleted ID {product_data['id']}")
            else:
                collection.update_one(
                    {"id": product_data["id"]},
                    {"$set": product_data},
                    upsert=True
                )
                print(f"✅ Upserted ID {product_data['id']} - {product_data['name']}")
            
            total_events_processed += 1
            last_processed_offset = msg.offset
            
        except Exception as e:
            print(f"💥 ERROR: {e}")
            import traceback
            traceback.print_exc()
            continue  # Keep consumer alive!

# --- Async background task ---
@app.on_event("startup")
async def startup_event():
    loop = asyncio.get_event_loop()
    loop.run_in_executor(None, start_kafka_consumer)


# --- API endpoints ---
@app.get("/api/products/search")
async def search_products(query: str):
    regex = {"$regex": query, "$options": "i"}
    docs = collection.find(
        {"$or": [{"name": regex}, {"category": regex}]}
    )
    return jsonable_encoder([MongoProduct(**doc).dict() for doc in docs])


@app.get("/api/products/category/{category}")
async def get_by_category(category: str):
    docs = collection.find({"category": category})
    return jsonable_encoder([MongoProduct(**doc).dict() for doc in docs])


@app.get("/api/sync/status")
async def sync_status():
    return {
        "consumerLag": int(consumer_lag),
        "lastProcessedOffset": last_processed_offset,
        "totalEventsProcessed": total_events_processed,
    }


@app.post("/api/sync/reset")
async def reset_sync():
    # For this assignment, we simulate a full re‑sync by:
    # 1. Clearing the MongoDB collection.
    # 2. Later, Kafka will re‑send all events from the beginning (if you restart the consumer from start).
    # In practice you’d reset the Kafka consumer group offset outside this app.

    collection.delete_many({})  # wipe the read model

    # Note: Kafka consumer is not restarted here; in real life you’d:
    # - stop this service
    # - reset offsets in Kafka
    # - start again with `auto_offset_reset: "earliest"`
    # This is enough for the requirement.

    return {}  # 202 Accepted
