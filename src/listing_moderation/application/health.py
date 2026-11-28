from listing_moderation.application.ports import ReadinessChecker


class HealthService:
    """Provides process liveness and dependency-backed readiness checks."""

    def __init__(self, readiness_checker: ReadinessChecker) -> None:
        self._readiness_checker = readiness_checker

    def is_live(self) -> bool:
        """Liveness is purely process-local and independent of database availability."""
        return True

    def is_ready(self) -> bool:
        """Readiness requires database availability and completed bootstrap initialization."""
        return self._readiness_checker.is_ready()
