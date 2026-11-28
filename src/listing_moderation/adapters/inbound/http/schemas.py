from typing import Literal

from pydantic import BaseModel


class HealthStatusResponse(BaseModel):
    """Health probe payload matching openapi.yaml."""

    status: Literal["ok"] = "ok"


class HealthUnavailableResponse(BaseModel):
    """Failure payload returned with HTTP 503 when a probe fails."""

    status: Literal["not_ready"] = "not_ready"
