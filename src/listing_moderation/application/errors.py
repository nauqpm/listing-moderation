class ApplicationError(Exception):
    """Base application-layer error."""


class DatabaseUnavailableError(ApplicationError):
    """Raised when PostgreSQL is temporarily unavailable or fails with a retryable infra error."""


class DatabaseInternalError(ApplicationError):
    """Raised on unexpected non-transient database errors without leaking driver diagnostics."""


class RequeueError(ApplicationError):
    """Static operator rejection safe to display on the internal CLI."""
