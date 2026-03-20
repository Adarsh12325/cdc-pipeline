import os
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from datetime import datetime
from typing import List, Optional
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, Numeric, DateTime, func
from sqlalchemy.orm import sessionmaker
from sqlalchemy.ext.declarative import declarative_base

# --- DB models ---
Base = declarative_base()

class DBProduct(Base):
    __tablename__ = "products"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String(255), nullable=False)
    price = Column(Numeric(10, 2), nullable=False)
    category = Column(String(100), nullable=False)
    stock = Column(Integer, nullable=False)
    created_at = Column(DateTime, default=func.now())
    updated_at = Column(DateTime, default=func.now())
    deleted_at = Column(DateTime, default=None)

# --- App config ---
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "products_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "password")

DATABASE_URL = (
    f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

engine = create_engine(DATABASE_URL)
Base.metadata.create_all(bind=engine)

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)

app = FastAPI(title="Write Service (PostgreSQL)", port=8080)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- Models ---
class ProductCreate(BaseModel):
    name: str
    price: float
    category: str
    stock: int

class ProductUpdate(BaseModel):
    name: str
    price: float
    category: str
    stock: int

class ProductResponse(BaseModel):
    id: int
    name: str
    price: float
    category: str
    stock: int
    createdAt: str
    updatedAt: str
    deletedAt: Optional[str]

    class Config:
        from_attributes = True

def db_to_response(db_prod: DBProduct) -> ProductResponse:
    return ProductResponse(
        id=db_prod.id,
        name=db_prod.name,
        price=float(db_prod.price),
        category=db_prod.category,
        stock=db_prod.stock,
        createdAt=db_prod.created_at.isoformat(),
        updatedAt=db_prod.updated_at.isoformat(),
        deletedAt=db_prod.deleted_at.isoformat() if db_prod.deleted_at else None,
    )

# --- Routes ---
@app.post("/api/products", status_code=201, response_model=ProductResponse)
def create_product(req: ProductCreate):
    with SessionLocal() as db:
        db_obj = DBProduct(
            name=req.name,
            price=req.price,
            category=req.category,
            stock=req.stock,
        )
        db.add(db_obj)
        db.commit()
        db.refresh(db_obj)
        return db_to_response(db_obj)

@app.put("/api/products/{id}", response_model=ProductResponse)
def update_product(id: int, req: ProductUpdate):
    with SessionLocal() as db:
        db_obj = db.query(DBProduct).filter(DBProduct.id == id).first()
        if not db_obj:
            raise HTTPException(status_code=404, detail="Product not found")
        if db_obj.deleted_at:
            raise HTTPException(status_code=400, detail="Cannot update soft‑deleted product")

        db_obj.name = req.name
        db_obj.price = req.price
        db_obj.category = req.category
        db_obj.stock = req.stock
        db_obj.updated_at = func.now()

        db.commit()
        db.refresh(db_obj)
        return db_to_response(db_obj)

@app.delete("/api/products/{id}", status_code=204)
def soft_delete_product(id: int):
    with SessionLocal() as db:
        db_obj = db.query(DBProduct).filter(DBProduct.id == id).first()
        if not db_obj:
            raise HTTPException(status_code=404, detail="Product not found")
        if db_obj.deleted_at:
            raise HTTPException(status_code=400, detail="Already deleted")

        db_obj.deleted_at = func.now()
        db_obj.updated_at = func.now()

        db.commit()
        return  # 204 No Content
