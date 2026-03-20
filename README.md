## A Real-Time Data Synchronization Pipeline with Debezium, Kafka, and PostgreSQL
A Change Data Capture (CDC) pipeline that syncs products from Write Service (FastAPI + Postgres) to Read Service (FastAPI + MongoDB) via Debezium and Kafka.

### Architecture
``text
Write Service (8080) 
     ↓ POST /api/products (201)
PostgreSQL + Debezium 
     ↓ CDC Events 
Kafka (products-cdc-topic)
     ↓ Consumer 
Read Service (8081) 
     ↓ MongoDB ← Products synced in <2s
``

### Quick Start
 1. Clone & setup
```
git clone <repo> cdc-pipeline
cd cdc-pipeline
cp .env.example .env
```
Edit .env with your values

 2. Start ALL services
```
docker-compose up -d
```
 3. Setup Debezium connector
```
chmod +x setup-debezium.sh
./setup-debezium.sh
```

 4. Run tests
```
pip install pytest requests pymongo
pytest test/ -v -s
```

 5. Test pipeline
```
curl -X POST http://localhost:8080/api/products \
  -H "Content-Type: application/json" \
  -d '{"name":"test","price":99.99,"category":"test","stock":10}'
```

#### Product appears in Read Service (localhost:8081/api/products/search?query=test) in <2s!

### Prerequisites
```
Docker & Docker Compose

Git

Python 3.9+ (for tests)

Git Bash / WSL / Linux terminal
```

### Detailed Setup
1. Environment Setup
``bash
cp .env.example .env
``
#### Edit .env - set passwords, ports, etc.

2. Database Schema
Table auto-created on first POST. Schema also in schema.sql.

3. Full Stack Start

#### Build & start (first time)
``bash
docker-compose up --build -d
``
#### Check services
``bash
docker-compose ps
docker-compose logs -f  # Follow logs
``
4. Debezium Connector
``bash
./setup-debezium.sh
``
#### Registers CDC connector for products table

5. Verify Services
#### All should show running
``bash
docker-compose ps
``

#### Check logs
``bash
docker-compose logs write-service
docker-compose logs read-service  
docker-compose logs debezium
``

### Testing
Run All Tests
``bash
pip install pytest requests pymongo
pytest test/ -v -s --tb=short
``
Test Files

```
Test                     	Purpose	                            Command
test/integration_test.py	CDC Pipeline (Write→Kafka→Mongo)	python test/integration_test.py
test/test_cdc_file.py	    Your CDC test	                    python test/test_cdc_file.py
test/test_write_service.py	Write API (201 Created)	            python test/test_write_service.py
test/test_read_service.py	Read API (/sync/status)         	python test/test_read_service.py
```
#### 100% Test Coverage - All must PASS!

### API Endpoints
Write Service (localhost:8080)
``text
POST /api/products
{
  "name": "iPhone 15", 
  "price": 999.99, 
  "category": "electronics", 
  "stock": 50
}
``
→ 201 Created + ID
Read Service (localhost:8081)
``text
GET /api/sync/status        → {"status": "synced", "lag": "0ms"}
GET /api/products/search?q=iphone  → [{"id":1,"name":"iPhone 15",...}]
``
### Troubleshooting
```
Issue	                           Solution
CDC Timeout	                       docker-compose logs read-service (check Kafka consumer)
Debezium Failed	                   ./setup-debezium.sh + docker-compose logs debezium
201 vs 200	                       201 = CREATED (REST standard) 
Port Conflict	                   Edit .env → WRITE_SERVICE_PORT=8080
Mongo Empty	                       Wait 2-5s after POST → CDC lag
```
### Debug Commands

#### Service status
``bash
docker-compose ps
``

#### Follow logs
``bash
docker-compose logs -f read-service
``

#### Restart specific service
``bash
docker-compose restart read-service
``

#### Full rebuild
``bash
docker-compose down && docker-compose up --build -d
``

### Project Structure
``text
cdc-pipeline/
├── .gitignore                    # Ignores temp files, caches, Docker volumes
├── docker-compose.yml           # Orchestrates 7 services (Postgres, Kafka, Debezium, etc.)
├── .env.example                 # Template for environment variables (passwords, ports)
├── README.md                    # Setup + run instructions
├── schema.sql                   # Postgres table schema definition
├── setup-debezium.sh            # Registers CDC connector for products table
│
├── postgres-init/               # Postgres auto-init scripts (runs on startup)
│   └── init.sql                 # Creates products table automatically
│
├── postgres-config/             # Custom Postgres configuration
│   └── custom.conf              # WAL settings for CDC, timeouts, connections
│
├── write-service/               # REST API → Postgres (FastAPI + SQLAlchemy)
│   ├── app.py                   # POST /api/products endpoint (returns 201)
│   ├── requirements.txt         # FastAPI, SQLAlchemy, Alembic
│   └── Dockerfile               # Python 3.11 + uvicorn
│
├── read-service/                # Kafka Consumer → MongoDB (FastAPI + PyMongo)
│   ├── app.py                   # Kafka consumer + GET /api/products/search
│   ├── requirements.txt         # kafka-python, pymongo, fastapi
│   └── Dockerfile               # Python 3.11 + uvicorn
│
└── test/                        # 100% test coverage (pytest)
    ├── integration_test.py      # End-to-end CDC: POST→Kafka→MongoDB
    ├── test_cdc_file.py         # Your existing CDC test
    ├── test_write_service.py    # Tests POST /api/products = 201
    └── test_read_service.py     # Tests GET /api/sync/status + search
``

### Success Criteria
* docker-compose up -d && ./setup-debezium.sh
* pytest test/ -v → 4/4 PASSED
* curl POST localhost:8080/api/products → 201 Created
* Product appears in localhost:8081/api/products/search <5s
* docker-compose logs read-service → "✅ SAVED: iPhone 15"

### Tech Stack
* Write: FastAPI + SQLAlchemy + PostgreSQL
* CDC: Debezium + Kafka + Zookeeper
* Read: FastAPI + PyMongo + Kafka Consumer
* Tests: pytest + requests + pymongo
* Infra: Docker Compose

