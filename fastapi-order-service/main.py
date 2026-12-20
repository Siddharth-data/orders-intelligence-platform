from datetime import date, timedelta

from fastapi import FastAPI, Depends, Query, HTTPException
from sqlalchemy import text
from sqlalchemy.orm import Session
from pydantic import BaseModel, Field

from database import get_db


app = FastAPI(
    title="Orders Data Engineering API",
    version="1.0.0"
)


# Root endpoint

@app.get("/")
def root():
    return {
        "service": "Orders API",
        "status": "running"
    }


# Health check

@app.get("/health")
def health(db: Session = Depends(get_db)):
    try:
        db.execute(text("SELECT 1"))

        return {
            "api": "healthy",
            "database": "healthy"
        }

    except Exception:
        raise HTTPException(
            status_code=503,
            detail="Database connection failed"
        )


# Customers

@app.get("/api/v1/customers")
def get_customers(db: Session = Depends(get_db)):

    result = db.execute(
        text("SELECT * FROM customers ORDER BY customer_id")
    ).mappings().all()

    return [dict(row) for row in result]


# Products

@app.get("/api/v1/products")
def get_products(db: Session = Depends(get_db)):

    result = db.execute(
        text("SELECT * FROM products ORDER BY product_id")
    ).mappings().all()

    return [dict(row) for row in result]


# Stores

@app.get("/api/v1/stores")
def get_stores(db: Session = Depends(get_db)):

    result = db.execute(
        text("SELECT * FROM stores ORDER BY store_id")
    ).mappings().all()

    return [dict(row) for row in result]


# Historical order extraction

@app.get("/api/v1/orders")
def get_orders(
    completed_date: date | None = None,
    shipped_date: date | None = None,
    db: Session = Depends(get_db)
):

    if completed_date and shipped_date:
        raise HTTPException(
            status_code=400,
            detail="Provide only one date filter"
        )

    params = {}

    if completed_date:

        query = text("""
            SELECT *
            FROM orders
            WHERE completed_at >= :start_date
              AND completed_at < :end_date
            ORDER BY order_id
        """)

        params = {
            "start_date": completed_date,
            "end_date": completed_date + timedelta(days=1)
        }

    elif shipped_date:

        query = text("""
            SELECT *
            FROM orders
            WHERE shipped_at >= :start_date
              AND shipped_at < :end_date
            ORDER BY order_id
        """)

        params = {
            "start_date": shipped_date,
            "end_date": shipped_date + timedelta(days=1)
        }

    else:

        query = text("""
            SELECT *
            FROM orders
            ORDER BY order_id
        """)

    result = db.execute(
        query, params
    ).mappings().all()

    return [dict(row) for row in result]


# CDC event extraction

@app.get("/api/v1/orders/changes")
def get_order_changes(
    limit: int = Query(default=1000, ge=1, le=5000),
    db: Session = Depends(get_db)
):

    query = text("""
        SELECT
            event_id,
            order_id,
            operation,
            old_data,
            new_data,
            changed_at
        FROM order_change_events
        WHERE processed_at IS NULL
        ORDER BY event_id
        LIMIT :limit
    """)

    result = db.execute(
        query,
        {"limit": limit}
    ).mappings().all()

    return [dict(row) for row in result]


# CDC acknowledgement schema

class CDCAcknowledgement(BaseModel):

    event_ids: list[int] = Field(
        min_length=1,
        max_length=5000
    )


# CDC checkpoint acknowledgement

@app.post("/api/v1/orders/changes/ack")
def acknowledge_changes(
    payload: CDCAcknowledgement,
    db: Session = Depends(get_db)
):

    event_ids = sorted(set(payload.event_ids))

    query = text("""
        UPDATE order_change_events
        SET processed_at = CURRENT_TIMESTAMP
        WHERE event_id = ANY(:event_ids)
          AND processed_at IS NULL
    """)

    try:

        result = db.execute(
            query,
            {"event_ids": event_ids}
        )

        updated_count = result.rowcount

        db.commit()

        return {
            "status": "success",
            "requested_count": len(event_ids),
            "acknowledged_count": updated_count
        }

    except Exception:

        db.rollback()
        raise