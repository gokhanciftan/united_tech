import os
import time
import pytest
from sqlalchemy import text
from app.main import app
from app.db import Base
from app.db import engine
from fastapi.testclient import TestClient
import sys
import pathlib

os.environ["DATABASE_URL"] = "postgresql+psycopg2://caseuser:casepass@localhost:5433/casedb"
os.environ["DB_SCHEMA"] = "test_schema"
os.environ["DB_STRICT_SCHEMA"] = "1"
os.environ["JWT_SECRET"] = "testsecret"
os.environ["JWT_EXPIRE_MIN"] = "60"
os.environ["DATA_DIR"] = "./data"
os.environ["SPARK_MASTER"] = "local[*]"
os.environ["AF_WEBHOOK_SECRET"] = "changeme"

ROOT = pathlib.Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _wait_db_ready(max_wait=20):
    t0 = time.time()
    while True:
        try:
            with engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return
        except Exception:
            if time.time() - t0 > max_wait:
                raise
            time.sleep(1)


@pytest.fixture(scope="session", autouse=True)
def _prepare_schema():
    _wait_db_ready()
    schema = os.environ["DB_SCHEMA"]
    with engine.begin() as conn:
        conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE;'))
        conn.execute(text(f'CREATE SCHEMA "{schema}";'))
        conn.execute(text(f'SET search_path TO "{schema}";'))
    Base.metadata.create_all(bind=engine)
    yield


@pytest.fixture(autouse=True)
def _truncate():
    schema = os.environ["DB_SCHEMA"]
    with engine.begin() as conn:
        tables = conn.execute(text("""
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = :schema AND table_type = 'BASE TABLE'
        """), {"schema": schema}).fetchall()
        if tables:
            listing = ", ".join(f'"{schema}"."{t[0]}"' for t in tables)
            conn.execute(text(f"TRUNCATE TABLE {listing} RESTART IDENTITY CASCADE;"))
    yield


@pytest.fixture()
def client():
    return TestClient(app)


@pytest.fixture()
def token(client):
    r = client.post("/login", json={"username": "alice"})
    assert r.status_code == 200, r.text
    return r.json()["access_token"]
