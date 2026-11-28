import json
from pathlib import Path

import pytest

from listing_moderation.adapters.outbound.filesystem.seed_loader import FilesystemSeedLoader
from listing_moderation.domain.reference_data import SeedValidationError

pytestmark = pytest.mark.unit


def _write_valid_seeds(target_dir: Path) -> None:
    (target_dir / "sellers.json").write_text(
        json.dumps(
            [
                {
                    "id": "s-1",
                    "name": "Seller One",
                    "trust_score": 80,
                    "verified": True,
                    "note": "trusted",
                }
            ]
        ),
        encoding="utf-8",
    )
    (target_dir / "categories.json").write_text(
        json.dumps([{"id": "c-1", "name": "Phones", "median_price_vnd": 6000000}]),
        encoding="utf-8",
    )
    (target_dir / "banned_keywords.json").write_text(
        json.dumps(["replica", "fake"]),
        encoding="utf-8",
    )


def test_loads_original_starter_seed_files(seed_dir: Path) -> None:
    dataset = FilesystemSeedLoader(seed_dir).load()

    assert len(dataset.sellers) == 8
    assert len(dataset.categories) == 5
    assert len(dataset.banned_keywords) == 6
    assert [s.id for s in dataset.sellers] == [f"s-100{i}" for i in range(1, 9)]
    assert [c.id for c in dataset.categories] == [
        "c-phones",
        "c-laptops",
        "c-motorbikes",
        "c-furniture",
        "c-fashion",
    ]
    assert [k.term for k in dataset.banned_keywords] == [
        "replica",
        "fake",
        "counterfeit",
        "stolen",
        "hang gia",
        "hang nhai",
    ]
    assert len(dataset.checksum) == 64


def test_checksum_is_deterministic_across_formatting(tmp_path: Path) -> None:
    dir_a = tmp_path / "a"
    dir_b = tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    _write_valid_seeds(dir_a)
    _write_valid_seeds(dir_b)

    # Rewrite dir_b sellers with different whitespace and key order.
    (dir_b / "sellers.json").write_text(
        '[\n  {\n    "note": "trusted",\n    "verified": true,\n'
        '    "trust_score": 80,\n    "name": "Seller One",\n    "id": "s-1"\n  }\n]\n',
        encoding="utf-8",
    )

    dataset_a = FilesystemSeedLoader(dir_a).load()
    dataset_b = FilesystemSeedLoader(dir_b).load()
    assert dataset_a.checksum == dataset_b.checksum


@pytest.mark.parametrize(
    "missing_file",
    ["sellers.json", "categories.json", "banned_keywords.json"],
)
def test_rejects_missing_seed_file(tmp_path: Path, missing_file: str) -> None:
    _write_valid_seeds(tmp_path)
    (tmp_path / missing_file).unlink()

    with pytest.raises(SeedValidationError, match="not found"):
        FilesystemSeedLoader(tmp_path).load()


def test_rejects_malformed_json(tmp_path: Path) -> None:
    _write_valid_seeds(tmp_path)
    (tmp_path / "categories.json").write_text("{not-json", encoding="utf-8")

    with pytest.raises(SeedValidationError, match="Malformed JSON"):
        FilesystemSeedLoader(tmp_path).load()


@pytest.mark.parametrize(
    ("filename", "payload"),
    [
        ("sellers.json", []),
        ("categories.json", []),
        ("banned_keywords.json", []),
        (
            "sellers.json",
            [{"id": "s-1", "name": "A", "trust_score": "90", "verified": True, "note": ""}],
        ),
        (
            "sellers.json",
            [{"id": "s-1", "name": "A", "trust_score": True, "verified": True, "note": ""}],
        ),
        (
            "sellers.json",
            [{"id": "s-1", "name": "A", "trust_score": 101, "verified": True, "note": ""}],
        ),
        (
            "sellers.json",
            [{"id": "s-1", "name": "A", "trust_score": 50, "verified": "true", "note": ""}],
        ),
        (
            "sellers.json",
            [
                {
                    "id": "s-1",
                    "name": "A",
                    "trust_score": 50,
                    "verified": True,
                    "note": "",
                    "extra_field": 1,
                }
            ],
        ),
        (
            "categories.json",
            [{"id": "c-1", "name": "Phones", "median_price_vnd": -1}],
        ),
        (
            "banned_keywords.json",
            ["   "],
        ),
        (
            "banned_keywords.json",
            ["Fake", "fake"],
        ),
        (
            "sellers.json",
            [
                {"id": "s-1", "name": "A", "trust_score": 50, "verified": True, "note": ""},
                {"id": "s-1", "name": "B", "trust_score": 60, "verified": False, "note": ""},
            ],
        ),
        (
            "categories.json",
            [
                {"id": "c-1", "name": "Phones", "median_price_vnd": 100},
                {"id": "c-1", "name": "Phones 2", "median_price_vnd": 200},
            ],
        ),
    ],
)
def test_rejects_invalid_seed_contents(tmp_path: Path, filename: str, payload: object) -> None:
    _write_valid_seeds(tmp_path)
    (tmp_path / filename).write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(SeedValidationError):
        FilesystemSeedLoader(tmp_path).load()
