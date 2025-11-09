from pydantic import BaseModel
from pydantic import Field
from typing import Optional
from typing import Any
from datetime import datetime


class LoginRequest(BaseModel):
    username: str = Field(min_length=1)


class TokenResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"


class EarnRequest(BaseModel):
    amount: float = Field(gt=0)


class EventCreate(BaseModel):
    type: str
    data: Optional[Any] = None


class BalanceResponse(BaseModel):
    username: str
    balance: float


class EventOut(BaseModel):
    id: int
    type: str
    data: Optional[Any] = None
    created_at: datetime


class StatsResponse(BaseModel):
    users: int
    events: int
    events_by_type: dict
