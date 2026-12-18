"""Pydantic v2 request/response schemas shared across admin API and runtime cache."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

BudgetUnit = Literal["tokens", "usd_micro"]
ReservationMode = Literal["worst_case", "incremental"]
BudgetPeriod = Literal["daily", "monthly"]


class TierSchema(BaseModel):
    name: str
    rpm_limit: int = Field(ge=1)
    window_ms: int = Field(default=60_000, ge=100)
    default_budget_unit: BudgetUnit = "usd_micro"
    default_budget_limit: int | None = Field(default=None, ge=0)
    allowed_models: list[str] = Field(default_factory=list)
    queue_weight: int = Field(default=1, ge=1)
    max_queue_wait_ms: int = Field(default=5000, ge=50)
    reservation_mode: ReservationMode = "worst_case"
    fail_open_rate_limit: bool = False


class TierUpdateRequest(BaseModel):
    rpm_limit: int | None = Field(default=None, ge=1)
    window_ms: int | None = Field(default=None, ge=100)
    default_budget_unit: BudgetUnit | None = None
    default_budget_limit: int | None = Field(default=None, ge=0)
    allowed_models: list[str] | None = None
    queue_weight: int | None = Field(default=None, ge=1)
    max_queue_wait_ms: int | None = Field(default=None, ge=50)
    reservation_mode: ReservationMode | None = None
    fail_open_rate_limit: bool | None = None


class VirtualKeyCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=128)
    tier: str = Field(default="free", min_length=1, max_length=32)
    allowed_models: list[str] = Field(default_factory=list)
    budget_unit: BudgetUnit | None = None
    budget_limit: int | None = Field(default=None, ge=0)
    budget_period: BudgetPeriod = "daily"


class VirtualKeyInfo(BaseModel):
    id: str
    key_prefix: str
    name: str
    tier: str
    allowed_models: list[str] = Field(default_factory=list)
    budget_unit: BudgetUnit | None = None
    budget_limit: int | None = None
    budget_period: BudgetPeriod = "daily"
    is_active: bool = True
    created_at: datetime | None = None


class VirtualKeyCreateResponse(VirtualKeyInfo):
    raw_key: str


class BudgetUpdateRequest(BaseModel):
    budget_unit: BudgetUnit
    budget_limit: int = Field(ge=0)
    budget_period: BudgetPeriod = "daily"


class IpBanCreateRequest(BaseModel):
    ip: str = Field(min_length=1, max_length=64)
    reason: str = ""


class IpBanInfo(BaseModel):
    ip: str
    reason: str
    created_at: datetime | None = None


class AuthTokenRequest(BaseModel):
    sub: str = Field(min_length=1)
    tier: str = Field(default="pro", min_length=1)
    expires_in_s: int = Field(default=3600, ge=10, le=86400)


class CallerIdentity(BaseModel):
    subject: str
    tier: str
    auth_type: Literal["virtual_key", "jwt", "anonymous"]
    client_ip: str
    key_id: str | None = None
    allowed_models: list[str] = Field(default_factory=list)
    budget_unit: BudgetUnit | None = None
    budget_limit: int | None = None
    budget_period: BudgetPeriod = "daily"
