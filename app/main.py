from __future__ import annotations

import logging
import os
import traceback
from decimal import Decimal
from pathlib import Path
from typing import List, Optional

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.auth import create_token, get_current_user, get_db
from app.db import Base, engine
from app.models import Event, User
from app.schemas import (
    BalanceResponse,
    EarnRequest,
    EventCreate,
    EventOut,
    LoginRequest,
    StatsResponse,
    TokenResponse,
)
from analytics.etl import run_pipeline


app = FastAPI(title="Case API (Spark + Postgres)")


# --- DB migrate (basit) ------------------------------------------------------


@app.on_event("startup")
def on_startup() -> None:
    Base.metadata.create_all(bind=engine)


@app.get("/")
def root() -> dict:
    return {"ok": True}


# --- Auth/Login --------------------------------------------------------------


@app.post("/login", response_model=TokenResponse)
def login(payload: LoginRequest,
          db: Session = Depends(get_db)) -> TokenResponse:
    username = payload.username.strip()
    if not username:
        raise HTTPException(status_code=400, detail="username required")

    user = db.query(User).filter_by(username=username).first()
    if not user:
        user = User(username=username, balance=Decimal("0"))
        db.add(user)
        db.commit()
        db.refresh(user)

    token = create_token(username)
    return TokenResponse(access_token=token)


# --- Balance -----------------------------------------------------------------


@app.get("/balance", response_model=BalanceResponse)
def balance(
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> BalanceResponse:
    db.refresh(user)
    return BalanceResponse(username=user.username,
                           balance=float(user.balance or 0))


# --- Earn --------------------------------------------------------------------


@app.post("/earn", response_model=BalanceResponse)
def earn(
    payload: EarnRequest,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> BalanceResponse:
    amt = Decimal(str(payload.amount))
    user.balance = (user.balance or Decimal("0")) + amt

    db.add(user)
    db.commit()
    db.refresh(user)

    evt_data = {"amount": float(amt)}  # JSON için Decimal -> float
    evt = Event(user_id=user.id, type="earn", data=evt_data)
    db.add(evt)
    db.commit()

    return BalanceResponse(username=user.username,
                           balance=float(user.balance or 0))


# --- Custom Event ------------------------------------------------------------


@app.post("/event", response_model=EventOut)
def create_event(
    payload: EventCreate,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> EventOut:
    evt = Event(user_id=user.id, type=payload.type, data=payload.data)
    db.add(evt)
    db.commit()
    db.refresh(evt)

    return EventOut(
        id=evt.id,
        type=evt.type,
        data=evt.data,
        created_at=evt.created_at,
    )


# --- Events list -------------------------------------------------------------


@app.get("/events", response_model=List[EventOut])
def list_events(
    limit: int = Query(100, ge=1, le=1000),
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> List[EventOut]:
    rows = (
        db.query(Event)
        .filter_by(user_id=user.id)
        .order_by(Event.created_at.desc())
        .limit(limit)
        .all()
    )

    return [
        EventOut(id=r.id,
                 type=r.type,
                 data=r.data,
                 created_at=r.created_at) for r in rows
    ]


# --- Stats -------------------------------------------------------------------


@app.get("/stats", response_model=StatsResponse)
def stats(
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> StatsResponse:
    users = db.query(User).count()
    events = db.query(Event).count()
    dist = dict(db.query(Event.type,
                         func.count(Event.id)).group_by(Event.type).all())

    return StatsResponse(users=users, events=events, events_by_type=dist)


# --- Track (query paramlarını event olarak yakala) ---------------------------


@app.get("/track")
def track(
    request: Request,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> dict:
    params = dict(request.query_params)
    evt = Event(user_id=user.id, type="track", data=params)
    db.add(evt)
    db.commit()
    db.refresh(evt)

    return {"ok": True, "id": evt.id, "data": params}


# --- Analytics: Spark ETL ----------------------------------------------------


@app.get("/run_pipeline")
def run_pipeline_get(
    data_dir: Optional[str] = Query(
        None,
        description="Varsayılan: DATA_DIR env veya 'data'",
    )
) -> dict:
    try:
        base = Path(data_dir or os.getenv("DATA_DIR", "data"))

        required = [
            "purchases_raw.csv",
            "confirmed_purchases.csv",
            "costs_daily.csv",
            "sessions.csv",
        ]
        missing = [f for f in required if not (base / f).exists()]
        if missing:
            raise FileNotFoundError(
                f"Missing CSV(s): {', '.join(missing)} under {base.resolve()}"
            )

        result = run_pipeline(str(base))
        return {"status": "success", "reports": result["reports"]}

    except FileNotFoundError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e

    except Exception as e:  # noqa: BLE001 (basit log için geniş yakalama)
        logging.exception("run_pipeline failed:\n%s", traceback.format_exc())
        raise HTTPException(
            status_code=500,
            detail=f"pipeline failed: {e.__class__.__name__}: {e}",
        ) from e
