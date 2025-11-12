def test_event_idempotency(client, token):
    h = {"Authorization": f"Bearer {token}", "Idempotency-Key": "evt-001"}
    body = {"type": "purchase",
            "data": {"product": "diamond_pack", "price": 19.99}}

    r1 = client.post("/event", headers=h, json=body)
    assert r1.status_code == 200
    e1 = r1.json()
    assert e1["type"] == "purchase"
    eid = e1["id"]

    # Aynı istek — aynı id dönmeli
    r2 = client.post("/event", headers=h, json=body)
    assert r2.status_code == 200
    e2 = r2.json()
    assert e2["id"] == eid

    # Farklı key — yeni id
    h2 = {"Authorization": f"Bearer {token}", "Idempotency-Key": "evt-002"}
    r3 = client.post("/event", headers=h2, json=body)
    assert r3.status_code == 200
    assert r3.json()["id"] != eid
