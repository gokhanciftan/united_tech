import os
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import declarative_base, sessionmaker

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg2://caseuser:casepass@localhost:5432/casedb",
)

DB_SCHEMA = os.getenv("DB_SCHEMA") or os.getenv("TEST_DB_SCHEMA") or ""
DB_STRICT_SCHEMA = os.getenv("DB_STRICT_SCHEMA", "0")


connect_args = {}
if DB_SCHEMA:
    if DB_STRICT_SCHEMA == "1":
        search_path = f'{DB_SCHEMA}'
    else:
        search_path = f'{DB_SCHEMA},public'
    connect_args["options"] = f"-csearch_path={search_path}"

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    connect_args=connect_args,
)

# şema yoksa oluştur
if DB_SCHEMA:
    with engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{DB_SCHEMA}";'))
        if DB_STRICT_SCHEMA == "1":
            conn.execute(text(f'SET search_path TO "{DB_SCHEMA}";'))
        else:
            conn.execute(text(f'SET search_path TO "{DB_SCHEMA}", public;'))

    @event.listens_for(engine, "connect")
    def _set_search_path(dbapi_connection, connection_record):
        cur = dbapi_connection.cursor()
        try:
            if DB_STRICT_SCHEMA == "1":
                cur.execute(f'SET search_path TO "{DB_SCHEMA}";')
            else:
                cur.execute(f'SET search_path TO "{DB_SCHEMA}", public;')
        finally:
            cur.close()

SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)
Base = declarative_base()
