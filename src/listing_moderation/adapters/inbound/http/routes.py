from typing import Annotated

from fastapi import APIRouter, Depends, Request, status
from fastapi.responses import JSONResponse

from listing_moderation.adapters.inbound.http.schemas import (
    HealthStatusResponse,
    HealthUnavailableResponse,
)
from listing_moderation.application.health import HealthService

router = APIRouter(tags=["health"])


def get_health_service(request: Request) -> HealthService:
    return request.app.state.health_service


HealthServiceDep = Annotated[HealthService, Depends(get_health_service)]


@router.get(
    "/livez",
    response_model=HealthStatusResponse,
    responses={status.HTTP_503_SERVICE_UNAVAILABLE: {"model": HealthUnavailableResponse}},
)
async def livez(health: HealthServiceDep) -> HealthStatusResponse | JSONResponse:
    if not health.is_live():
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content=HealthUnavailableResponse().model_dump(),
        )
    return HealthStatusResponse(status="ok")


@router.get(
    "/readyz",
    response_model=HealthStatusResponse,
    responses={status.HTTP_503_SERVICE_UNAVAILABLE: {"model": HealthUnavailableResponse}},
)
def readyz(health: HealthServiceDep) -> HealthStatusResponse | JSONResponse:
    if not health.is_ready():
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content=HealthUnavailableResponse().model_dump(),
        )
    return HealthStatusResponse(status="ok")
