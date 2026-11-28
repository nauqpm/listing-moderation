import pytest
from fastapi.testclient import TestClient

from listing_moderation.adapters.inbound.http.app import create_app
from listing_moderation.application.health import HealthService

pytestmark = pytest.mark.unit


class _StubReadinessChecker:
    def __init__(self, ready: bool) -> None:
        self._ready = ready
        self.calls = 0

    def is_ready(self) -> bool:
        self.calls += 1
        return self._ready


def test_livez_succeeds_without_checking_database() -> None:
    checker = _StubReadinessChecker(ready=False)
    app = create_app(health_service=HealthService(checker))

    with TestClient(app) as client:
        response = client.get("/livez")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert checker.calls == 0


def test_readyz_returns_200_when_ready() -> None:
    checker = _StubReadinessChecker(ready=True)
    app = create_app(health_service=HealthService(checker))

    with TestClient(app) as client:
        response = client.get("/readyz")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    assert checker.calls == 1


def test_readyz_returns_503_when_not_ready() -> None:
    checker = _StubReadinessChecker(ready=False)
    app = create_app(health_service=HealthService(checker))

    with TestClient(app) as client:
        response = client.get("/readyz")

    assert response.status_code == 503
    assert response.json() == {"status": "not_ready"}
    assert checker.calls == 1


@pytest.mark.parametrize(
    ("method", "path", "expected_status"),
    [
        ("GET", "/v1/listings", 405),
        ("GET", "/v1/listings/listing-1", 404),
        ("POST", "/v1/listings/listing-1/decision", 404),
    ],
)
def test_unimplemented_business_endpoints_are_not_stubbed_as_success(
    method: str, path: str, expected_status: int
) -> None:
    app = create_app(health_service=HealthService(_StubReadinessChecker(ready=True)))

    with TestClient(app) as client:
        response = client.request(method, path)

    assert response.status_code == expected_status
