from datetime import datetime, timedelta, timezone

from app.db import SessionLocal
from app.models import Event, User


def test_stats_user_filter(client, token):
    h = {"Authorization": f"Bearer {token}", "Idempotency-Key": "earn-x"}
    client.post("/earn", headers=h, json={"amount": 10})

    h2 = {"Authorization": f"Bearer {token}",
          "Idempotency-Key": "evt-x"}
    client.post("/event", headers=h2,
                json={"type": "purchase", "data": {"p": 1}})

    r = client.get("/stats",
                   headers={"Authorization": f"Bearer {token}"},
                   params={"userId": 1})
    assert r.status_code == 200
    data = r.json()
    assert data["users"] == 1
    assert data["events"] == sum(data["events_by_type"].values())


def test_stats_date_filter(client, token):
    db = SessionLocal()
    try:
        u = db.query(User).filter_by(username="alice").first()
        old = Event(user_id=u.id, type="legacy", data={"x": 1})
        db.add(old)
        db.commit()
        old.created_at = datetime.now(tz=timezone.utc) - timedelta(days=10)
        db.add(old)
        db.commit()
    finally:
        db.close()

    r = client.get("/stats", headers={"Authorization": f"Bearer {token}"}, params={
        "start_date": (datetime.now(tz=timezone.utc) - timedelta(days=3)).strftime("%Y-%m-%d"),
        "end_date": datetime.now(tz=timezone.utc).strftime("%Y-%m-%d"),
        "userId": 1,
    })
    assert r.status_code == 200
    data = r.json()
    assert "legacy" not in data["events_by_type"]
