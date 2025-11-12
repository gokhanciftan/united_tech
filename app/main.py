from __future__ import annotations

import base64
import csv
import hashlib
import hmac
import logging
import os
import traceback
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from sqlalchemy import func
from sqlalchemy.orm import Session

from app.auth import create_token, get_current_user, get_db
from app.db import Base, engine
from app.models import AfPostbackRaw, Event, User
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

AF_WEBHOOK_SECRET = os.getenv("AF_WEBHOOK_SECRET", "changeme")

app = FastAPI(title="Case API (Spark + Postgres)")


# --- DB migrate  ------------------------------------------------------

@app.on_event("startup")
def on_startup() -> None:
    Base.metadata.create_all(bind=engine)


@app.get("/")
def root() -> dict:
    return {"ok": True}


# ---- Utils -----------------------------------------------------------------


def _hmac_matches(raw: bytes, header_sig: str, secret: str) -> bool:
    if not header_sig:
        return False
    mac = hmac.new(secret.encode(), raw, hashlib.sha256).digest()
    sig_hex = mac.hex()
    sig_b64 = base64.b64encode(mac).decode()
    return header_sig.strip() in {sig_hex, sig_hex.upper(), sig_b64}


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
    idem_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> BalanceResponse:
    if idem_key:
        prev = (
            db.query(Event)
            .filter_by(user_id=user.id, type="earn", idempotency_key=idem_key)
            .first()
        )
        if prev:
            db.refresh(user)
            bal = prev.data.get("balance_after") if prev.data else None
            return BalanceResponse(
                username=user.username,
                balance=float(bal if bal is not None else (user.balance or 0)),
            )

    amt = Decimal(str(payload.amount))
    user.balance = (user.balance or Decimal("0")) + amt
    db.add(user)
    db.commit()
    db.refresh(user)

    evt_data = {"amount": float(amt),
                "balance_after": float(user.balance or 0)}
    evt = Event(
        user_id=user.id,
        type="earn",
        data=evt_data,
        idempotency_key=idem_key,
    )
    db.add(evt)
    db.commit()

    return BalanceResponse(username=user.username,
                           balance=float(user.balance or 0))


# --- Custom Event ------------------------------------------------------------


@app.post("/event", response_model=EventOut)
def event(
    payload: EventCreate,
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
    idem_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> EventOut:
    if idem_key is not None:
        idem_key = idem_key.strip() or None

    if idem_key:
        prev = (
            db.query(Event)
            .filter(
                Event.user_id == user.id,
                Event.type == payload.type,
                Event.idempotency_key == idem_key,
            )
            .first()
        )
        if prev:
            return {
                "id": prev.id,
                "type": prev.type,
                "data": prev.data,
                "created_at": prev.created_at,
            }

    evt = Event(
        user_id=user.id,
        type=payload.type,
        data=payload.data,
        idempotency_key=idem_key,
    )
    db.add(evt)
    db.commit()
    db.refresh(evt)

    return {
        "id": evt.id,
        "type": evt.type,
        "data": evt.data,
        "created_at": evt.created_at,
    }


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
        EventOut(id=r.id, type=r.type, data=r.data, created_at=r.created_at)
        for r in rows
    ]


# --- Stats -------------------------------------------------------------------


@app.get("/stats", response_model=StatsResponse)
def stats(
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
    start_date: Optional[str] = Query(None, description="UTC YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="UTC YYYY-MM-DD"),
    userId: Optional[int] = Query(None, description="Belirli kullanıcı ID"),
) -> StatsResponse:
    base_q = db.query(Event)

    def parse_utc_date(s: str) -> datetime:
        return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=timezone.utc)

    if start_date:
        base_q = base_q.filter(Event.created_at >= parse_utc_date(start_date))
    if end_date:
        base_q = base_q.filter(
            Event.created_at < parse_utc_date(end_date) + timedelta(days=1)
        )
    if userId is not None:
        base_q = base_q.filter(Event.user_id == userId)

    filtered = base_q.with_entities(Event.id,
                                    Event.user_id,
                                    Event.type).subquery()

    events = db.query(func.count(filtered.c.id)).scalar() or 0
    users = db.query(func.count(func.distinct(filtered.c.user_id))).scalar() or 0

    dist_rows = (
        db.query(filtered.c.type, func.count(filtered.c.id))
        .group_by(filtered.c.type)
        .all()
    )
    events_by_type = {t: int(n) for t, n in dist_rows}

    return StatsResponse(
        users=int(users),
        events=int(events),
        events_by_type=events_by_type,
    )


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


# --- AppsFlyer Postback Webhook ---------------------------------------------


@app.post("/af/postback")
async def af_postback(
    request: Request,
    af_signature: str = Header(None, alias="af-signature"),
    user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
) -> dict:
    raw = await request.body()
    if not _hmac_matches(raw, af_signature or "", AF_WEBHOOK_SECRET):
        raise HTTPException(status_code=401, detail="invalid signature")

    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="invalid json body")

    headers_dict = {k.lower(): v for k, v in request.headers.items()}
    row = AfPostbackRaw(
        headers=headers_dict,
        body=payload,
        signature_valid=True,
        appsflyer_id=str(payload.get("appsflyer_id") or ""),
        event_time_utc=str(payload.get("event_time_utc") or ""),
        event_name=str(payload.get("event_name") or ""),
        revenue_usd=payload.get("revenue_usd"),
        receipt_id=str(payload.get("receipt_id") or ""),
        campaign=str(payload.get("campaign") or ""),
    )
    db.add(row)
    db.commit()

    data_dir = Path(os.getenv("DATA_DIR", "data"))
    data_dir.mkdir(parents=True, exist_ok=True)
    csv_path = data_dir / "af_postbacks_raw.csv"

    write_header = not csv_path.exists()
    with open(csv_path, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(
            f,
            fieldnames=[
                "appsflyer_id",
                "event_name",
                "event_time_utc",
                "revenue_usd",
                "receipt_id",
                "campaign",
                "status",
            ],
        )
        if write_header:
            w.writeheader()
        w.writerow(
            {
                "appsflyer_id": row.appsflyer_id,
                "event_name": row.event_name or "purchase",
                "event_time_utc": row.event_time_utc,
                "revenue_usd": payload.get("revenue_usd"),
                "receipt_id": row.receipt_id,
                "campaign": row.campaign,
                "status": None,
            }
        )

    return {"ok": True}
