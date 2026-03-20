import pytest
import requests

def test_read_service_endpoints():
    """Test read service API endpoints"""
    # Sync status
    resp = requests.get("http://localhost:8081/api/sync/status", timeout=5)
    assert resp.status_code in [200, 201]
    
    # Search endpoint  
    resp = requests.get("http://localhost:8081/api/products/search?query=test", timeout=5)
    assert resp.status_code == 200
    assert isinstance(resp.json(), list)
    
    print("✅ Read service endpoints OK")
