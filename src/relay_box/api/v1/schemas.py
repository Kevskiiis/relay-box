"""HTTP boundary request and response schemas for the v1 API."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, field_validator, model_validator

from relay_box.core.url_policy import validate_destination_url
from relay_box.core.validation import validate_subscriptions


class EndpointCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    url: str
    events: list[str]

    @field_validator("url")
    @classmethod
    def check_url(cls, value: str) -> str:
        return validate_destination_url(value)

    @field_validator("events")
    @classmethod
    def check_events(cls, value: list[str]) -> list[str]:
        return validate_subscriptions(value)


class EndpointPatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    url: str | None = None
    events: list[str] | None = None
    status: Literal["active", "paused"] | None = None

    @field_validator("url")
    @classmethod
    def check_url(cls, value: str | None) -> str:
        if value is None:
            raise ValueError("null is not allowed")
        return validate_destination_url(value)

    @field_validator("events")
    @classmethod
    def check_events(cls, value: list[str] | None) -> list[str]:
        if value is None:
            raise ValueError("null is not allowed")
        return validate_subscriptions(value)

    @model_validator(mode="after")
    def check_nonempty(self) -> "EndpointPatchRequest":
        if not self.model_fields_set or (
            "status" in self.model_fields_set and self.status is None
        ):
            raise ValueError("empty or null patch")
        return self


class EndpointResponse(BaseModel):
    id: str
    url: str
    events: list[str]
    status: Literal["active", "paused"]
    circuit_open: bool
    destination_revision: int
    version: int
    created_at: datetime
    updated_at: datetime


class EndpointSecretResponse(EndpointResponse):
    signing_secret: str


class EndpointListResponse(BaseModel):
    items: list[EndpointResponse]
    next_cursor: str | None


class EventAcceptedResponse(BaseModel):
    event_id: str
    queued_deliveries: int


class EventMetadataResponse(BaseModel):
    event_id: str
    event_type: str
    queued_deliveries: int
    created_at: datetime


class DeliveryResponse(BaseModel):
    id: str
    event_id: str
    endpoint_id: str
    state: Literal["pending", "retrying", "delivered", "dead_letter"]
    generation: int
    attempt_count: int
    generation_attempt_count: int
    next_attempt_at: datetime
    last_outcome: str | None
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None
    blocker: Literal["destination_changed", "paused", "circuit_open"] | None


class DeliveryListResponse(BaseModel):
    items: list[DeliveryResponse]
    next_cursor: str | None


class DeliveryAttemptResponse(BaseModel):
    attempt_number: int
    generation: int
    outcome: str
    http_status: int | None
    latency_ms: int | None
    created_at: datetime


class DeliveryAttemptListResponse(BaseModel):
    items: list[DeliveryAttemptResponse]
    next_cursor: str | None


class ReplayAcceptedResponse(BaseModel):
    delivery_id: str
    generation: int
