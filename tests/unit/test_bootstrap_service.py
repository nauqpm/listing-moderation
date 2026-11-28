import pytest

from listing_moderation.application.bootstrap import BootstrapService
from listing_moderation.application.ports import BootstrapSummary
from listing_moderation.domain.reference_data import (
    BannedKeyword,
    Category,
    SeedDataset,
    SeedValidationError,
    Seller,
)

pytestmark = pytest.mark.unit


class _StubSeedLoader:
    def __init__(self, dataset: SeedDataset | None = None, error: Exception | None = None) -> None:
        self._dataset = dataset
        self._error = error

    def load(self) -> SeedDataset:
        if self._error is not None:
            raise self._error
        assert self._dataset is not None
        return self._dataset


class _RecordingStore:
    def __init__(self, events: list[str]) -> None:
        self._events = events

    def upsert_reference_data(self, dataset: SeedDataset) -> BootstrapSummary:
        self._events.append("upsert")
        return BootstrapSummary(
            sellers_upserted=len(dataset.sellers),
            categories_upserted=len(dataset.categories),
            banned_keywords_upserted=len(dataset.banned_keywords),
            seed_checksum=dataset.checksum,
        )


def _sample_dataset() -> SeedDataset:
    return SeedDataset(
        sellers=(Seller(id="s-1", name="Alice", trust_score=90, verified=True, note="ok"),),
        categories=(Category(id="c-1", name="Phones", median_price_vnd=6_000_000),),
        banned_keywords=(BannedKeyword.from_term("replica"),),
        checksum="abc123",
    )


def test_bootstrap_runs_load_then_migrate_then_upsert() -> None:
    events: list[str] = []

    class _RecordingLoader:
        def load(self) -> SeedDataset:
            events.append("load")
            return _sample_dataset()

    service = BootstrapService(
        seed_loader=_RecordingLoader(),
        store=_RecordingStore(events),
        migrate=lambda: events.append("migrate"),
    )

    summary = service.run()

    assert events == ["load", "migrate", "upsert"]
    assert summary == BootstrapSummary(
        sellers_upserted=1,
        categories_upserted=1,
        banned_keywords_upserted=1,
        seed_checksum="abc123",
    )


def test_bootstrap_does_not_migrate_or_write_when_seed_validation_fails() -> None:
    events: list[str] = []
    service = BootstrapService(
        seed_loader=_StubSeedLoader(error=SeedValidationError("bad seed")),
        store=_RecordingStore(events),
        migrate=lambda: events.append("migrate"),
    )

    with pytest.raises(SeedValidationError, match="bad seed"):
        service.run()

    assert events == []
