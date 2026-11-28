import hashlib
import json
from pathlib import Path
from typing import Any

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    StrictStr,
    TypeAdapter,
    ValidationError,
)

from listing_moderation.domain.reference_data import (
    BannedKeyword,
    Category,
    SeedDataset,
    SeedValidationError,
    Seller,
)


class _SellerSeedModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: StrictStr = Field(min_length=1)
    name: StrictStr = Field(min_length=1)
    trust_score: StrictInt = Field(ge=0, le=100)
    verified: StrictBool
    note: StrictStr = ""


class _CategorySeedModel(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: StrictStr = Field(min_length=1)
    name: StrictStr = Field(min_length=1)
    median_price_vnd: StrictInt = Field(ge=0)


_SELLERS_ADAPTER = TypeAdapter(list[_SellerSeedModel])
_CATEGORIES_ADAPTER = TypeAdapter(list[_CategorySeedModel])
_KEYWORDS_ADAPTER = TypeAdapter(list[StrictStr])


class FilesystemSeedLoader:
    """Loads and validates reference seed JSON files from a directory."""

    def __init__(self, seed_dir: Path) -> None:
        self._seed_dir = seed_dir

    def load(self) -> SeedDataset:
        sellers_raw = self._read_json("sellers.json")
        categories_raw = self._read_json("categories.json")
        keywords_raw = self._read_json("banned_keywords.json")

        seller_models = self._validate(_SELLERS_ADAPTER, sellers_raw, "sellers.json")
        category_models = self._validate(_CATEGORIES_ADAPTER, categories_raw, "categories.json")
        keyword_strings = self._validate(_KEYWORDS_ADAPTER, keywords_raw, "banned_keywords.json")

        sellers = tuple(
            Seller(
                id=item.id,
                name=item.name,
                trust_score=item.trust_score,
                verified=item.verified,
                note=item.note,
            )
            for item in seller_models
        )
        categories = tuple(
            Category(
                id=item.id,
                name=item.name,
                median_price_vnd=item.median_price_vnd,
            )
            for item in category_models
        )
        banned_keywords = tuple(BannedKeyword.from_term(term) for term in keyword_strings)

        checksum = _compute_checksum(sellers, categories, banned_keywords)
        return SeedDataset(
            sellers=sellers,
            categories=categories,
            banned_keywords=banned_keywords,
            checksum=checksum,
        )

    def _read_json(self, filename: str) -> Any:
        path = self._seed_dir / filename
        if not path.is_file():
            raise SeedValidationError(f"Required seed file not found: {path}")
        try:
            content = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise SeedValidationError(f"Failed to read seed file {path}: {exc}") from exc
        try:
            return json.loads(content)
        except json.JSONDecodeError as exc:
            raise SeedValidationError(f"Malformed JSON in seed file {path}: {exc}") from exc

    @staticmethod
    def _validate[T](adapter: TypeAdapter[T], raw: Any, filename: str) -> T:
        try:
            return adapter.validate_python(raw)
        except ValidationError as exc:
            raise SeedValidationError(f"Invalid seed schema in {filename}: {exc}") from exc


def _compute_checksum(
    sellers: tuple[Seller, ...],
    categories: tuple[Category, ...],
    banned_keywords: tuple[BannedKeyword, ...],
) -> str:
    canonical = {
        "sellers": [
            {
                "id": s.id,
                "name": s.name,
                "trust_score": s.trust_score,
                "verified": s.verified,
                "note": s.note,
            }
            for s in sorted(sellers, key=lambda item: item.id)
        ],
        "categories": [
            {
                "id": c.id,
                "name": c.name,
                "median_price_vnd": c.median_price_vnd,
            }
            for c in sorted(categories, key=lambda item: item.id)
        ],
        "banned_keywords": [
            {"term": k.term, "normalized_term": k.normalized_term}
            for k in sorted(banned_keywords, key=lambda item: item.normalized_term)
        ],
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
