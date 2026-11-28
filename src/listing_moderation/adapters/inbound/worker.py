from __future__ import annotations

import logging
import random
import signal
import sys
import threading
import time
from types import FrameType

from sqlalchemy import Engine

from listing_moderation.adapters.outbound.postgres.engine import create_db_engine
from listing_moderation.adapters.outbound.postgres.moderation import (
    PostgresAutomatedModerationUnitOfWork,
)
from listing_moderation.application.errors import DatabaseInternalError, DatabaseUnavailableError
from listing_moderation.application.moderation import (
    AutomatedModerationService,
    ModerationPassResult,
    ModerationPassStatus,
    PublicationPassStatus,
)
from listing_moderation.config import Settings, load_settings

logger = logging.getLogger(__name__)


def create_worker_engine(settings: Settings) -> Engine:
    """Create a dedicated worker DB engine: one connection per slot, zero overflow."""
    return create_db_engine(
        settings.database_url,
        connect_timeout_seconds=settings.db_connect_timeout_seconds,
        pool_size=settings.worker_concurrency,
        max_overflow=0,
        pool_timeout_seconds=settings.db_pool_timeout_seconds,
        lock_timeout_ms=settings.db_lock_timeout_ms,
        statement_timeout_ms=settings.db_statement_timeout_ms,
        idle_in_transaction_timeout_ms=settings.db_idle_in_transaction_timeout_ms,
    )


def compute_backoff_seconds(*, consecutive_errors: int, base_ms: int, max_ms: int) -> float:
    """Compute bounded exponential backoff in seconds for repeated infrastructure failures."""
    if consecutive_errors <= 1:
        return min(base_ms, max_ms) / 1000.0
    delay_ms = min(max_ms, base_ms * (2 ** min(consecutive_errors - 1, 16)))
    return delay_ms / 1000.0


class ModerationWorkerPool:
    """Concurrent polling worker pool driving AutomatedModerationService."""

    def __init__(
        self,
        service: AutomatedModerationService,
        *,
        concurrency: int = 2,
        poll_interval_ms: int = 200,
        error_backoff_ms: int = 1000,
        max_error_backoff_ms: int = 30000,
        listing_ttl_seconds: int | None = None,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1.")
        if poll_interval_ms <= 0:
            raise ValueError("poll_interval_ms must be > 0.")
        if listing_ttl_seconds is not None and listing_ttl_seconds <= 0:
            raise ValueError("listing_ttl_seconds must be positive when enabled.")
        self._service = service
        self._concurrency = concurrency
        self._poll_interval_seconds = poll_interval_ms / 1000.0
        self._error_backoff_ms = error_backoff_ms
        self._max_error_backoff_ms = max_error_backoff_ms
        self._listing_ttl_seconds = listing_ttl_seconds
        self._stop_event = threading.Event()
        self._threads: list[threading.Thread] = []

    @property
    def stop_event(self) -> threading.Event:
        return self._stop_event

    @property
    def is_running(self) -> bool:
        return any(thread.is_alive() for thread in self._threads)

    def start(self) -> None:
        """Start all worker execution slots."""
        if self._threads:
            raise RuntimeError("ModerationWorkerPool has already been started.")
        self._stop_event.clear()
        for slot_index in range(1, self._concurrency + 1):
            thread = threading.Thread(
                target=self._run_slot,
                args=(slot_index,),
                name=f"moderation-worker-{slot_index}",
                daemon=False,
            )
            self._threads.append(thread)
            thread.start()

    def request_stop(self) -> None:
        """Signal all worker slots to stop after finishing any in-flight pass."""
        self._stop_event.set()

    def stop(self, *, timeout: float = 15.0) -> bool:
        """Request shutdown and wait up to timeout seconds for all slots to exit."""
        self.request_stop()
        return self.join(timeout=timeout)

    def join(self, *, timeout: float = 15.0) -> bool:
        """Wait for all worker threads to terminate within the total timeout budget."""
        deadline = time.monotonic() + max(0.0, timeout)
        for thread in self._threads:
            remaining = max(0.0, deadline - time.monotonic())
            thread.join(timeout=remaining)
        return all(not thread.is_alive() for thread in self._threads)

    def _run_slot(self, slot_id: int) -> None:
        consecutive_errors = 0
        logger.info("Worker slot %d started", slot_id)
        while not self._stop_event.is_set():
            try:
                recovery = self._service.recover_next_auto_approved()
                if recovery.status is PublicationPassStatus.PUBLISHED:
                    logger.info(
                        "Worker slot %d recovered publication listing_id=%s",
                        slot_id,
                        recovery.listing_id,
                    )
                elif recovery.status is PublicationPassStatus.DEFERRED_FAILURE:
                    logger.warning(
                        "Worker slot %d deferred auto_approved listing_id=%s "
                        "after publication failure (retry_delay_ms=%s)",
                        slot_id,
                        recovery.listing_id,
                        recovery.defer_ms,
                    )
                if self._stop_event.is_set():
                    break
                result = self._service.process_next_pending()
                self._log_pending(slot_id, result)
                expiry_idle = self._run_expiry_pass(slot_id)
            except (DatabaseUnavailableError, DatabaseInternalError) as exc:
                consecutive_errors += 1
                backoff = compute_backoff_seconds(
                    consecutive_errors=consecutive_errors,
                    base_ms=self._error_backoff_ms,
                    max_ms=self._max_error_backoff_ms,
                )
                logger.warning(
                    "Worker slot %d database failure: error_type=%s backoff_s=%.2f",
                    slot_id,
                    type(exc).__name__,
                    backoff,
                )
                self._stop_event.wait(backoff)
                continue
            except Exception as exc:
                consecutive_errors += 1
                backoff = compute_backoff_seconds(
                    consecutive_errors=consecutive_errors,
                    base_ms=self._error_backoff_ms,
                    max_ms=self._max_error_backoff_ms,
                )
                logger.error(
                    "Worker slot %d unexpected failure: error_type=%s backoff_s=%.2f",
                    slot_id,
                    type(exc).__name__,
                    backoff,
                )
                self._stop_event.wait(backoff)
                continue

            consecutive_errors = 0
            if (
                recovery.status is PublicationPassStatus.IDLE
                and result.status is ModerationPassStatus.IDLE
                and expiry_idle
            ):
                self._stop_event.wait(self._poll_interval_seconds)
        logger.info("Worker slot %d stopped", slot_id)

    def _run_expiry_pass(self, slot_id: int) -> bool:
        """Expire at most one published listing when TTL is enabled; return True when idle."""
        if self._listing_ttl_seconds is None or self._stop_event.is_set():
            return True
        expiry = self._service.expire_next_published(ttl_seconds=self._listing_ttl_seconds)
        if expiry.status is ModerationPassStatus.PROCESSED:
            logger.info("Worker slot %d expired listing_id=%s", slot_id, expiry.listing_id)
        elif expiry.status is ModerationPassStatus.DEFERRED_CONTENTION:
            logger.debug(
                "Worker slot %d deferred published listing_id=%s on seller lock contention (%sms)",
                slot_id,
                expiry.listing_id,
                expiry.defer_ms,
            )
        elif expiry.status is ModerationPassStatus.DEFERRED_FAILURE:
            logger.warning(
                "Worker slot %d deferred published listing_id=%s "
                "after expiry failure (retry_delay_ms=%s)",
                slot_id,
                expiry.listing_id,
                expiry.defer_ms,
            )
        return expiry.status is ModerationPassStatus.IDLE

    @staticmethod
    def _log_pending(slot_id: int, result: ModerationPassResult) -> None:
        if result.status is ModerationPassStatus.PROCESSED:
            logger.info(
                "Worker slot %d moderated listing_id=%s status=%s outcome=%s",
                slot_id,
                result.listing_id,
                result.listing_status.value if result.listing_status else None,
                result.outcome.value if result.outcome else None,
            )
        elif result.status is ModerationPassStatus.DEFERRED_CONTENTION:
            logger.debug(
                "Worker slot %d deferred listing_id=%s on seller lock contention (%sms)",
                slot_id,
                result.listing_id,
                result.defer_ms,
            )
        elif result.status is ModerationPassStatus.DEFERRED_FAILURE:
            logger.warning(
                "Worker slot %d deferred listing_id=%s "
                "after processing failure (retry_delay_ms=%s)",
                slot_id,
                result.listing_id,
                result.defer_ms,
            )


def build_worker_pool(settings: Settings) -> tuple[ModerationWorkerPool, Engine]:
    """Construct the dedicated worker engine, service, and worker pool."""
    engine = create_worker_engine(settings)
    uow = PostgresAutomatedModerationUnitOfWork(engine)
    min_defer = settings.worker_contention_defer_min_ms
    max_defer = settings.worker_contention_defer_max_ms
    service = AutomatedModerationService(
        uow,
        contention_defer_ms=lambda: random.randint(min_defer, max_defer),
    )
    pool = ModerationWorkerPool(
        service,
        concurrency=settings.worker_concurrency,
        poll_interval_ms=settings.worker_poll_interval_ms,
        error_backoff_ms=settings.worker_error_backoff_ms,
        max_error_backoff_ms=settings.worker_max_error_backoff_ms,
        listing_ttl_seconds=settings.listing_ttl_seconds,
    )
    return pool, engine


def run_worker(settings: Settings | None = None) -> int:
    """Run the background automated moderation worker until SIGTERM/SIGINT."""
    resolved = settings or load_settings()
    pool, engine = build_worker_pool(resolved)
    received_signal: list[int] = []

    def _handle_signal(signum: int, _frame: FrameType | None) -> None:
        if not received_signal:
            received_signal.append(signum)
        pool.request_stop()

    previous_sigterm = signal.getsignal(signal.SIGTERM)
    previous_sigint = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    try:
        logger.info(
            "Starting moderation worker pool: concurrency=%d poll_interval_ms=%d "
            "listing_ttl_seconds=%s",
            resolved.worker_concurrency,
            resolved.worker_poll_interval_ms,
            resolved.listing_ttl_seconds if resolved.listing_ttl_seconds else "disabled",
        )
        pool.start()
        while not pool.stop_event.wait(timeout=0.5):
            if not pool.is_running:
                break
        if received_signal:
            logger.info(
                "Worker received signal %d; initiating graceful shutdown",
                received_signal[0],
            )
        stopped_cleanly = pool.stop(timeout=resolved.worker_shutdown_timeout_seconds)
        if not stopped_cleanly:
            logger.warning(
                "Worker shutdown timed out after %.1fs with active slots",
                resolved.worker_shutdown_timeout_seconds,
            )
            return 1
        return 0
    finally:
        signal.signal(signal.SIGTERM, previous_sigterm)
        signal.signal(signal.SIGINT, previous_sigint)
        engine.dispose()
        logger.info("Worker database engine disposed")


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    try:
        settings = load_settings()
        logging.getLogger().setLevel(getattr(logging, settings.log_level.upper(), logging.INFO))
        return run_worker(settings)
    except Exception as exc:
        logger.error(
            "Worker terminated with startup/runtime error: error_type=%s",
            type(exc).__name__,
        )
        return 1


if __name__ == "__main__":
    sys.exit(main())
