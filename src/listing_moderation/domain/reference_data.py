from collections.abc import Iterable
from dataclasses import dataclass


class SeedValidationError(ValueError):
    """Raised when seed reference data fails structural or domain validation."""


@dataclass(frozen=True, slots=True)
class Seller:
    """Reference seller record loaded from seed data."""

    id: str
    name: str
    trust_score: int
    verified: bool
    note: str

    def __post_init__(self) -> None:
        if not self.id.strip():
            raise SeedValidationError("Seller id must not be blank.")
        if not self.name.strip():
            raise SeedValidationError(f"Seller '{self.id}' name must not be blank.")
        if isinstance(self.trust_score, bool) or not (0 <= self.trust_score <= 100):
            raise SeedValidationError(
                f"Seller '{self.id}' trust_score must be an integer between 0 and 100."
            )
        if not isinstance(self.verified, bool):
            raise SeedValidationError(f"Seller '{self.id}' verified must be a boolean.")


@dataclass(frozen=True, slots=True)
class Category:
    """Reference category record loaded from seed data."""

    id: str
    name: str
    median_price_vnd: int

    def __post_init__(self) -> None:
        if not self.id.strip():
            raise SeedValidationError("Category id must not be blank.")
        if not self.name.strip():
            raise SeedValidationError(f"Category '{self.id}' name must not be blank.")
        if isinstance(self.median_price_vnd, bool) or self.median_price_vnd < 0:
            raise SeedValidationError(
                f"Category '{self.id}' median_price_vnd must be a non-negative integer."
            )


@dataclass(frozen=True, slots=True)
class BannedKeyword:
    """Reference banned keyword preserving the verbatim seed term and normalized lookup key."""

    term: str
    normalized_term: str

    @classmethod
    def from_term(cls, term: str) -> "BannedKeyword":
        cleaned = term.strip()
        if not cleaned:
            raise SeedValidationError("Banned keyword must not be blank.")
        return cls(term=term, normalized_term=cleaned.casefold())

    def __post_init__(self) -> None:
        if not self.term.strip():
            raise SeedValidationError("Banned keyword term must not be blank.")
        expected = self.term.strip().casefold()
        if self.normalized_term != expected:
            raise SeedValidationError(
                f"Banned keyword normalized_term '{self.normalized_term}' "
                f"does not match '{expected}'."
            )


@dataclass(frozen=True, slots=True)
class SeedDataset:
    """Validated snapshot of all reference seed data."""

    sellers: tuple[Seller, ...]
    categories: tuple[Category, ...]
    banned_keywords: tuple[BannedKeyword, ...]
    checksum: str

    def __post_init__(self) -> None:
        if not self.sellers:
            raise SeedValidationError("Seed sellers list must not be empty.")
        if not self.categories:
            raise SeedValidationError("Seed categories list must not be empty.")
        if not self.banned_keywords:
            raise SeedValidationError("Seed banned_keywords list must not be empty.")
        if not self.checksum.strip():
            raise SeedValidationError("Seed checksum must not be blank.")

        _ensure_unique((s.id for s in self.sellers), "seller id")
        _ensure_unique((c.id for c in self.categories), "category id")
        _ensure_unique((k.normalized_term for k in self.banned_keywords), "banned keyword")


def _ensure_unique(values: Iterable[str], label: str) -> None:
    seen: set[str] = set()
    for value in values:
        if value in seen:
            raise SeedValidationError(f"Duplicate {label}: '{value}'.")
        seen.add(value)
