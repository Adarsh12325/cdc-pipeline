import pytest
import requests
import time
from pymongo import MongoClient

@pytest.fixture(scope="module")
def setup_pipeline():
    client = MongoClient("mongodb://localhost:27017")
    db = client["products_read_db"]
    db.products.delete_many({})
    yield db.products
    client.close()

def test_full_cdc_pipeline(setup_pipeline):
    """END-TO-END CDC TEST"""
    payload = {"name": "cdc-test", "price": 123.45, "category": "test", "stock": 50}
    
    # Create in Postgres (201 = CREATED ✓)
    resp = requests.post("http://localhost:8080/api/products", json=payload)
    assert resp.status_code == 201  # FIXED: 201 not 200
    product_id = resp.json()["id"]
    
    # Wait for MongoDB
    for _ in range(20):
        docs = list(setup_pipeline.find({"id": product_id}))
        if docs:
            doc = docs[0]
            assert doc["name"] == "cdc-test"
            print(f"✅ CDC WORKS! Product {product_id} in MongoDB")
            return
        time.sleep(1)
    pytest.fail("CDC failed - timeout")
