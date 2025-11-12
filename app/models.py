from sqlalchemy import Column
from sqlalchemy import Integer
from sqlalchemy import String
from sqlalchemy import Numeric
from sqlalchemy import ForeignKey
from sqlalchemy import JSON
from sqlalchemy import DateTime
from sqlalchemy import func
from sqlalchemy import Boolean
from sqlalchemy import UniqueConstraint

from sqlalchemy.orm import relationship
from .db import Base


class User(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True)
    username = Column(String(64), unique=True, index=True, nullable=False)
    balance = Column(Numeric(12, 2), nullable=False, default=0)
    events = relationship("Event", back_populates="user", cascade="all,delete")


class Event(Base):
    __tablename__ = "events"
    __table_args__ = (
        UniqueConstraint("user_id",
                         "type",
                         "idempotency_key",
                         name="uq_event_idem"),
    )

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer,
                     ForeignKey("users.id", ondelete="CASCADE"),
                     nullable=False,
                     index=True)
    type = Column(String(64), nullable=False, index=True)
    data = Column(JSON, nullable=True)
    created_at = Column(DateTime(timezone=True), server_default=func.now())
    idempotency_key = Column(String(128),
                             nullable=True,
                             index=True)

    user = relationship("User", back_populates="events")


class AfPostbackRaw(Base):
    __tablename__ = "af_postbacks_raw"
    id = Column(Integer, primary_key=True)
    received_at = Column(DateTime(timezone=True),
                         server_default=func.now(), index=True)
    headers = Column(JSON, nullable=True)
    body = Column(JSON, nullable=True)
    signature_valid = Column(Boolean, nullable=False,
                             default=False, index=True)

    appsflyer_id = Column(String(128), index=True)
    event_time_utc = Column(String(40), index=True)
    event_name = Column(String(64), index=True)
    revenue_usd = Column(Numeric(12, 2))
    receipt_id = Column(String(128), index=True)
    campaign = Column(String(256), index=True)
