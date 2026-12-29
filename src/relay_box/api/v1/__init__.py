"""Version 1 HTTP router bundle."""

from fastapi import APIRouter

from relay_box.api.v1 import deliveries, endpoints, events

v1_router = APIRouter()
v1_router.include_router(endpoints.router)
v1_router.include_router(events.router)
v1_router.include_router(deliveries.router)

__all__ = ["v1_router"]
