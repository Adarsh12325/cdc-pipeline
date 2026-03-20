import pytest
import requests

def test_write_service():
    """Test write service creates products"""
    payload = {"name": "write-test", "price": 99.99, "category": "test", "stock": 100}
    resp = requests.post("http://localhost:8080/api/products", json=payload, timeout=10)
    assert resp.status_code == 201  # CREATED
    data = resp.json()
    assert data["name"] == "write-test"
    assert "id" in data and data["id"] > 0
    print(f"✅ Write service OK: ID {data['id']}")
