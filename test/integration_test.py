import requests
import time
from pymongo import MongoClient

print("🚀 Starting CDC integration test...")

def test_cdc():
    client = MongoClient('mongodb://localhost:27017', serverSelectionTimeoutMS=5000)
    db = client['products_read_db']
    db.products.delete_many({})
    print("🧹 MongoDB cleaned")
    
    # Create product (201 = CREATED)
    resp = requests.post('http://localhost:8080/api/products', 
                        json={'name':'cdc-test','price':100,'category':'test','stock':10},
                        timeout=10)
    assert resp.status_code == 201
    pid = resp.json()['id']
    print(f"✅ Created product ID: {pid}")
    
    # Wait 60s max for CDC
    for i in range(60):
        docs = list(db.products.find({'id': pid}))
        if docs:
            doc = docs[0]
            print(f"✅ CDC SUCCESS! Product {pid}: {doc['name']} (price={doc.get('price', 'N/A')})")
            client.close()
            exit(0)
        if i % 10 == 0:
            print(f"⏳ Waiting {i}s... (checking ID {pid})")
        time.sleep(1)
    
    print("❌ CDC TIMEOUT - Check docker logs:")
    print("docker-compose logs read-service")
    client.close()
    exit(1)

if __name__ == '__main__':
    test_cdc()
