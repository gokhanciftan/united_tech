def test_earn_idempotency(client, token):
    h = {"Authorization": f"Bearer {token}", "Idempotency-Key": "earn-abc-001"}
    r1 = client.post("/earn", headers=h, json={"amount": 10})
    assert r1.status_code == 200
    bal1 = r1.json()["balance"]
    assert bal1 == 10.0

    # Aynı istek tekrar — bakiye artmamalı
    r2 = client.post("/earn", headers=h, json={"amount": 10})
    assert r2.status_code == 200
    bal2 = r2.json()["balance"]
    assert bal2 == 10.0

    # Farklı key — yeni işlem
    h2 = {"Authorization": f"Bearer {token}",
          "Idempotency-Key": "earn-abc-002"}
    r3 = client.post("/earn", headers=h2, json={"amount": 5})
    assert r3.status_code == 200
    assert r3.json()["balance"] == 15.0
