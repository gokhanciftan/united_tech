def test_login_and_protected(client, token):
    assert token and isinstance(token, str)

    r = client.get("/balance", headers={"Authorization": f"Bearer {token}"})
    assert r.status_code == 200
    data = r.json()
    assert data["username"] == "alice"
    assert data["balance"] == 0.0


def test_protected_requires_token(client):
    r = client.get("/balance")
    assert r.status_code == 401
