from __future__ import annotations

import itertools
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest

from listing_moderation.adapters.inbound.http.schemas import (
    DecisionResponse,
    ListingResponse,
    ReasonResponse,
)
from listing_moderation.adapters.outbound.filesystem.seed_loader import FilesystemSeedLoader
from listing_moderation.domain import moderation as moderation_module
from listing_moderation.domain.listings import (
    AutomatedOutcome,
    DuplicateIdentity,
    ListingStatus,
    ListingView,
)
from listing_moderation.domain.moderation import (
    PRICE_VND_MAX,
    TRUSTED_SELLER_THRESHOLD,
    ActiveDuplicateCandidate,
    AutomatedModerationResult,
    DuplicateCheckResult,
    DuplicateCheckUnavailableError,
    ModerationFactError,
    ModerationListingInput,
    ModerationReason,
    evaluate_automated_moderation,
    evaluate_post_r1_moderation,
    evaluate_pre_duplicate_moderation,
    evaluate_r1_banned_keywords,
    evaluate_r2_price_anomaly,
    evaluate_r3_duplicate,
    evaluate_r4_trusted_seller,
    evaluate_r5_unverified_seller,
)
from listing_moderation.domain.reference_data import (
    BannedKeyword,
    Category,
    SeedDataset,
    SeedValidationError,
    Seller,
)

pytestmark = pytest.mark.unit

LISTING_ID_A = UUID("11111111-1111-4111-8111-111111111111")
LISTING_ID_B = UUID("22222222-2222-4222-8222-222222222222")
LISTING_ID_C = UUID("33333333-3333-4333-8333-333333333333")


@pytest.fixture(scope="module")
def seed_dataset(seed_dir: Path) -> SeedDataset:
    return FilesystemSeedLoader(seed_dir).load()


@pytest.fixture(scope="module")
def seed_keywords(seed_dataset: SeedDataset) -> tuple[BannedKeyword, ...]:
    return seed_dataset.banned_keywords


@pytest.fixture(scope="module")
def seed_sellers_by_id(seed_dataset: SeedDataset) -> dict[str, Seller]:
    return {seller.id: seller for seller in seed_dataset.sellers}


@pytest.fixture(scope="module")
def seed_categories_by_id(seed_dataset: SeedDataset) -> dict[str, Category]:
    return {category.id: category for category in seed_dataset.categories}


def _make_listing(
    *,
    listing_id: UUID = LISTING_ID_A,
    seller_id: str = "s-1002",
    category_id: str = "c-phones",
    title: str = "iPhone 15 Pro Max 256GB",
    description: str = "Used for 3 months, full box, original receipt included.",
    price_vnd: int = 6_000_000,
) -> ModerationListingInput:
    return ModerationListingInput(
        id=listing_id,
        seller_id=seller_id,
        category_id=category_id,
        title=title,
        description=description,
        price_vnd=price_vnd,
    )


def _make_seller(
    *,
    seller_id: str = "s-1002",
    trust_score: int = 64,
    verified: bool = True,
) -> Seller:
    return Seller(
        id=seller_id,
        name=f"Seller {seller_id}",
        trust_score=trust_score,
        verified=verified,
        note="",
    )


def _make_category(
    *,
    category_id: str = "c-phones",
    median_price_vnd: int = 6_000_000,
) -> Category:
    return Category(
        id=category_id,
        name=f"Category {category_id}",
        median_price_vnd=median_price_vnd,
    )


def _make_candidate(
    *,
    listing_id: UUID = LISTING_ID_B,
    status: ListingStatus = ListingStatus.PUBLISHED,
    seller_id: str = "s-1002",
    category_id: str = "c-phones",
    price_vnd: int = 6_000_000,
    title: str = "iPhone 15 Pro Max 256GB",
    description: str = "Used for 3 months, full box, original receipt included.",
) -> ActiveDuplicateCandidate:
    return ActiveDuplicateCandidate(
        listing_id=listing_id,
        status=status,
        identity=DuplicateIdentity.from_listing_content(
            seller_id=seller_id,
            category_id=category_id,
            price_vnd=price_vnd,
            title=title,
            description=description,
        ),
    )


# ---------------------------------------------------------------------------
# R1 — Banned keyword detection
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "expected_term", "expected_methods"),
    [
        # All original seed keywords (literal, case-insensitive)
        ("Luxury replica watch", "replica", ["literal"]),
        ("Brand new FAKE shoes", "fake", ["literal"]),
        ("CoUnTeRfEiT luxury bag", "counterfeit", ["literal"]),
        ("STOLEN bike quick sale", "stolen", ["literal"]),
        ("Ban hang gia re", "hang gia", ["literal"]),
        ("Do hang nhai cao cap", "hang nhai", ["literal"]),
        # Word boundaries with punctuation / hyphen delimiter
        ("fake-phone clearance", "fake", ["literal"]),
        ("(replica) edition", "replica", ["literal"]),
        ("Item is stolen!", "stolen", ["literal"]),
        # Unicode NFKC & whitespace variants
        ("Selling ｆａｋｅ headphones", "fake", ["literal"]),
        ("Ban hang\u00a0\t\ngia hom nay", "hang gia", ["literal"]),
        ("Do hang\u3000nhai\u2003moi", "hang nhai", ["literal"]),
        # Explicit Vietnamese aliases (NFC, uppercase, NFD, Unicode whitespace)
        ("Ban hàng giả chat luong thap", "hang gia", ["vietnamese_alias"]),
        ("BÁN HÀNG GIẢ GIÁ RẺ", "hang gia", ["vietnamese_alias"]),
        ("Ban ha\u0300ng   gia\u0309 moi", "hang gia", ["vietnamese_alias"]),
        ("Bán hàng nhái loại 1", "hang nhai", ["vietnamese_alias"]),
        ("HA\u0300NG\u00a0NHA\u0301I cao cap", "hang nhai", ["vietnamese_alias"]),
        # Controlled hyphen obfuscation
        ("Selling f-a-k-e watch", "fake", ["hyphen_obfuscation"]),
        ("F-A-K-E phone", "fake", ["hyphen_obfuscation"]),
        ("r-e-p-l-i-c-a bag", "replica", ["hyphen_obfuscation"]),
        ("Ban hang-gia nhanh", "hang gia", ["hyphen_obfuscation"]),
        ("Ban hàng-giả nhanh", "hang gia", ["vietnamese_alias", "hyphen_obfuscation"]),
        ("Ban hàng-nhái nhanh", "hang nhai", ["vietnamese_alias", "hyphen_obfuscation"]),
        ("h-a-n-g g-i-a", "hang gia", ["hyphen_obfuscation"]),
        # Controlled dotted obfuscation
        ("This is f.a.k.e item", "fake", ["dotted_obfuscation"]),
        ("This is f.a.k.e.", "fake", ["dotted_obfuscation"]),
        ("F.A.K.E, do not buy", "fake", ["dotted_obfuscation"]),
        ("s.t.o.l.e.n laptop", "stolen", ["dotted_obfuscation"]),
        ("hang.gia chuan", "hang gia", ["dotted_obfuscation"]),
        ("hàng.giả 100%", "hang gia", ["vietnamese_alias", "dotted_obfuscation"]),
        ("hàng.nhái.", "hang nhai", ["vietnamese_alias", "dotted_obfuscation"]),
        ("h.a.n.g g.i.a", "hang gia", ["dotted_obfuscation"]),
    ],
)
def test_r1_matches_expected_seed_terms_and_controlled_variants(
    seed_keywords: tuple[BannedKeyword, ...],
    text: str,
    expected_term: str,
    expected_methods: list[str],
) -> None:
    reasons = evaluate_r1_banned_keywords(
        _make_listing(title=text, description="Clean description"),
        seed_keywords,
    )

    assert len(reasons) == 1
    reason = reasons[0]
    assert reason.rule_id == "R1"
    assert expected_term in reason.message
    assert reason.detail == {
        "keyword": expected_term,
        "matched_fields": ["title"],
        "match_methods": expected_methods,
    }


@pytest.mark.parametrize(
    "text",
    [
        # Word-boundary nonmatches (including underscore as \w)
        "fake_phone case",
        "my_fake_item",
        "faker autograph card",
        "unfake certificate",
        "fake123 model",
        "replicated database textbook",
        "counterfeiting prevention guide",
        "unstolen bicycle",
        # Dotted and hyphenated obfuscation boundary nonmatches
        "f.a.k.e.r edition",
        "a.f.a.k.e token",
        "f.a.k.e.com",
        "f-a-k-e-r edition",
        "a-f-a-k-e token",
        "f..a.k.e typo",
        # Legitimate Vietnamese text — no broad accent-stripping false positives
        "Mặt hàng giá rẻ bất ngờ",
        "Hàng gia dụng chính hãng mới 100%",
        "Hàng giá tốt nhất thị trường",
        "Trà hoa nhài thơm ngon",
        "Hàng nhài khô nguyên chất",
        # No accent stripping on English words, no leetspeak, no fuzzy, no homoglyphs
        "réplica vintage poster",
        "stólen name tag",
        "f4ke watch",
        "f@ke watch",
        "faake watch",
        "phake watch",
        "f\u0430ke watch",  # Cyrillic small letter a (U+0430)
        "   ",
    ],
)
def test_r1_does_not_false_positive_on_legitimate_or_out_of_policy_text(
    seed_keywords: tuple[BannedKeyword, ...],
    text: str,
) -> None:
    listing = _make_listing(title=text, description=text)
    assert evaluate_r1_banned_keywords(listing, seed_keywords) == ()


def test_r1_evaluates_title_and_description_independently_without_cross_field_matches(
    seed_keywords: tuple[BannedKeyword, ...],
) -> None:
    assert (
        evaluate_r1_banned_keywords(_make_listing(title="hang", description="gia"), seed_keywords)
        == ()
    )
    assert (
        evaluate_r1_banned_keywords(_make_listing(title="f.a", description="k.e"), seed_keywords)
        == ()
    )


def test_r1_reports_title_description_or_both_and_deduplicates_repeated_hits(
    seed_keywords: tuple[BannedKeyword, ...],
) -> None:
    reasons_desc = evaluate_r1_banned_keywords(
        _make_listing(
            title="Clean phone title",
            description="This item is stolen, definitely STOLEN!",
        ),
        seed_keywords,
    )
    assert len(reasons_desc) == 1
    assert reasons_desc[0].detail == {
        "keyword": "stolen",
        "matched_fields": ["description"],
        "match_methods": ["literal"],
    }
    assert "stolen" in reasons_desc[0].message

    reasons_both = evaluate_r1_banned_keywords(
        _make_listing(title="hang gia moi", description="Canh bao: hàng giả va hàng.giả"),
        seed_keywords,
    )
    assert len(reasons_both) == 1
    assert reasons_both[0].detail == {
        "keyword": "hang gia",
        "matched_fields": ["title", "description"],
        "match_methods": ["literal", "vietnamese_alias", "dotted_obfuscation"],
    }
    assert "hang gia" in reasons_both[0].message


def test_r1_collects_all_distinct_keywords_in_deterministic_order_and_preserves_original_term(
    seed_keywords: tuple[BannedKeyword, ...],
) -> None:
    listing = _make_listing(
        title="Stolen replica watch",
        description="Also f.a.k.e and hàng nhái",
    )
    forward = evaluate_r1_banned_keywords(listing, seed_keywords)
    reversed_order = evaluate_r1_banned_keywords(listing, tuple(reversed(seed_keywords)))

    assert forward == reversed_order
    assert [r.detail["keyword"] for r in forward if r.detail is not None] == [
        "fake",
        "hang nhai",
        "replica",
        "stolen",
    ]
    assert all(
        r.detail is not None and r.detail["keyword"] in r.message for r in forward
    )

    custom_reasons = evaluate_r1_banned_keywords(
        _make_listing(title="counterfeit bag", description=""),
        (BannedKeyword.from_term("CounterFeit"),),
    )
    assert len(custom_reasons) == 1
    assert "CounterFeit" in custom_reasons[0].message
    assert custom_reasons[0].detail == {
        "keyword": "CounterFeit",
        "matched_fields": ["title"],
        "match_methods": ["literal"],
    }


def test_r1_rejects_missing_empty_or_duplicate_keyword_facts() -> None:
    listing = _make_listing()
    with pytest.raises(ModerationFactError):
        evaluate_r1_banned_keywords(listing, None)  # type: ignore[arg-type]
    with pytest.raises(ModerationFactError):
        evaluate_r1_banned_keywords(listing, ())
    with pytest.raises(ModerationFactError):
        evaluate_r1_banned_keywords(
            listing,
            (BannedKeyword.from_term("fake"), BannedKeyword.from_term("FAKE")),
        )


# ---------------------------------------------------------------------------
# R2 — Price anomaly detection
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("category_id", "median_price_vnd", "price_vnd", "expected_direction"),
    [
        # All 5 original seed categories: below, exact lower, exact upper, above
        ("c-phones", 6_000_000, 1_999_999, "below_lower_bound"),
        ("c-phones", 6_000_000, 2_000_000, None),
        ("c-phones", 6_000_000, 18_000_000, None),
        ("c-phones", 6_000_000, 18_000_001, "above_upper_bound"),
        ("c-laptops", 18_000_000, 5_999_999, "below_lower_bound"),
        ("c-laptops", 18_000_000, 6_000_000, None),
        ("c-laptops", 18_000_000, 54_000_000, None),
        ("c-laptops", 18_000_000, 54_000_001, "above_upper_bound"),
        # Non-divisible seed medians (32M and 2.5M)
        ("c-motorbikes", 32_000_000, 10_666_666, "below_lower_bound"),
        ("c-motorbikes", 32_000_000, 10_666_667, None),
        ("c-motorbikes", 32_000_000, 96_000_000, None),
        ("c-motorbikes", 32_000_000, 96_000_001, "above_upper_bound"),
        ("c-furniture", 2_500_000, 833_333, "below_lower_bound"),
        ("c-furniture", 2_500_000, 833_334, None),
        ("c-furniture", 2_500_000, 7_500_000, None),
        ("c-furniture", 2_500_000, 7_500_001, "above_upper_bound"),
        ("c-fashion", 450_000, 149_999, "below_lower_bound"),
        ("c-fashion", 450_000, 150_000, None),
        ("c-fashion", 450_000, 1_350_000, None),
        ("c-fashion", 450_000, 1_350_001, "above_upper_bound"),
        # Small non-divisible medians
        ("c-custom", 10, 3, "below_lower_bound"),
        ("c-custom", 10, 4, None),
        ("c-custom", 10, 30, None),
        ("c-custom", 10, 31, "above_upper_bound"),
        ("c-custom", 100, 33, "below_lower_bound"),
        ("c-custom", 100, 34, None),
        # Zero price and zero median (agrees with Category and DB >= 0 invariant)
        ("c-fashion", 450_000, 0, "below_lower_bound"),
        ("c-free", 0, 0, None),
        ("c-free", 0, 1, "above_upper_bound"),
        # Maximum signed int64 price (no overflow)
        ("c-phones", 6_000_000, PRICE_VND_MAX, "above_upper_bound"),
        ("c-max", PRICE_VND_MAX, PRICE_VND_MAX, None),
        # Float64 precision trap: median = 3 * (2**53 + 1); float division rounds down to 2**53
        ("c-huge", 3 * ((1 << 53) + 1), 1 << 53, "below_lower_bound"),
        ("c-huge", 3 * ((1 << 53) + 1), (1 << 53) + 1, None),
    ],
)
def test_r2_exact_integer_boundaries(
    seed_categories_by_id: dict[str, Category],
    category_id: str,
    median_price_vnd: int,
    price_vnd: int,
    expected_direction: str | None,
) -> None:
    if category_id in seed_categories_by_id:
        category = seed_categories_by_id[category_id]
        assert category.median_price_vnd == median_price_vnd
    else:
        category = _make_category(category_id=category_id, median_price_vnd=median_price_vnd)

    reason = evaluate_r2_price_anomaly(
        _make_listing(category_id=category_id, price_vnd=price_vnd),
        category,
    )

    if expected_direction is None:
        assert reason is None
    else:
        assert reason is not None
        assert reason.rule_id == "R2"
        assert reason.detail == {
            "category_id": category_id,
            "price_vnd": price_vnd,
            "median_price_vnd": median_price_vnd,
            "direction": expected_direction,
        }


def test_r2_rejects_missing_mismatched_or_invalid_reference_facts() -> None:
    listing = _make_listing(category_id="c-phones", price_vnd=6_000_000)

    with pytest.raises(ModerationFactError):
        evaluate_r2_price_anomaly(listing, None)  # type: ignore[arg-type]

    with pytest.raises(ModerationFactError):
        evaluate_r2_price_anomaly(
            listing,
            _make_category(category_id="c-laptops", median_price_vnd=18_000_000),
        )

    # Category enforces >= 0 and non-bool; R2 also enforces signed int64 upper bound.
    for invalid_median in (-1, True, False):
        with pytest.raises(SeedValidationError):
            _make_category(
                category_id="c-phones",
                median_price_vnd=invalid_median,  # type: ignore[arg-type]
            )

    with pytest.raises(ModerationFactError):
        evaluate_r2_price_anomaly(
            listing,
            _make_category(category_id="c-phones", median_price_vnd=PRICE_VND_MAX + 1),
        )

    for invalid_price in (-1, True, False, 100.0, PRICE_VND_MAX + 1):
        with pytest.raises(ModerationFactError):
            _make_listing(price_vnd=invalid_price)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# R3 — Duplicate listing evaluation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("active_status", [ListingStatus.AUTO_APPROVED, ListingStatus.PUBLISHED])
def test_r3_detects_active_duplicate_including_normalized_case_and_whitespace(
    active_status: ListingStatus,
) -> None:
    listing = _make_listing(
        listing_id=LISTING_ID_A,
        title="  Đie\u0302\u0323n   Thoa\u0323i  iPhone 15! ",
        description="Máy\tđẹp\n99%\u00a0zin",
    )
    candidate = _make_candidate(
        listing_id=LISTING_ID_B,
        status=active_status,
        seller_id="s-1002",
        category_id="c-phones",
        price_vnd=6_000_000,
        title="điện thoại iphone 15!",
        description="máy đẹp 99% zin",
    )

    reason = evaluate_r3_duplicate(listing, DuplicateCheckResult.completed([candidate]))

    assert reason is not None
    assert reason.rule_id == "R3"
    assert reason.detail == {
        "duplicate_listing_id": str(LISTING_ID_B),
        "duplicate_status": active_status.value,
    }
    assert str(LISTING_ID_B) in reason.message


@pytest.mark.parametrize(
    "inactive_status",
    [
        ListingStatus.PENDING,
        ListingStatus.NEEDS_HUMAN,
        ListingStatus.AUTO_REJECTED,
        ListingStatus.REJECTED,
        ListingStatus.EXPIRED,
    ],
)
def test_r3_ignores_non_active_statuses(inactive_status: ListingStatus) -> None:
    listing = _make_listing(listing_id=LISTING_ID_A)
    candidate = ActiveDuplicateCandidate(
        listing_id=LISTING_ID_B,
        status=inactive_status,
        identity=listing.duplicate_identity,
    )
    assert evaluate_r3_duplicate(listing, DuplicateCheckResult.completed([candidate])) is None


def test_r3_excludes_self_even_when_active() -> None:
    listing = _make_listing(listing_id=LISTING_ID_A)
    self_candidate = ActiveDuplicateCandidate(
        listing_id=LISTING_ID_A,
        status=ListingStatus.PUBLISHED,
        identity=listing.duplicate_identity,
    )
    assert evaluate_r3_duplicate(listing, DuplicateCheckResult.completed([self_candidate])) is None


@pytest.mark.parametrize(
    "overrides",
    [
        {"seller_id": "s-1001"},
        {"category_id": "c-laptops"},
        {"price_vnd": 6_000_001},
        {"title": "iPhone 15 Pro Max 512GB"},
        {"description": "Different description"},
        {"title": "iPhone 15 Pro Max 256GB!"},
        {"title": "ｉＰｈｏｎｅ 15 Pro Max 256GB"},
    ],
)
def test_r3_does_not_match_when_any_identity_component_differs(
    overrides: dict[str, Any],
) -> None:
    listing = _make_listing(
        listing_id=LISTING_ID_A,
        title="iPhone 15 Pro Max 256GB",
        description="Hàng mới 99%",
    )
    candidate_kwargs: dict[str, Any] = {
        "listing_id": LISTING_ID_B,
        "status": ListingStatus.PUBLISHED,
        "seller_id": listing.seller_id,
        "category_id": listing.category_id,
        "price_vnd": listing.price_vnd,
        "title": listing.title,
        "description": listing.description,
    }
    candidate_kwargs.update(overrides)
    candidate = _make_candidate(**candidate_kwargs)
    assert evaluate_r3_duplicate(listing, DuplicateCheckResult.completed([candidate])) is None


def test_r3_preserves_vietnamese_accents_in_duplicate_identity() -> None:
    listing = _make_listing(listing_id=LISTING_ID_A, title="Hàng mới 99%")
    candidate = _make_candidate(
        listing_id=LISTING_ID_B,
        status=ListingStatus.PUBLISHED,
        seller_id=listing.seller_id,
        category_id=listing.category_id,
        price_vnd=listing.price_vnd,
        title="Hang moi 99%",
        description=listing.description,
    )
    assert evaluate_r3_duplicate(listing, DuplicateCheckResult.completed([candidate])) is None


def test_r3_selects_deterministically_when_multiple_active_candidates_exist() -> None:
    listing = _make_listing(listing_id=LISTING_ID_A)
    cand_b = ActiveDuplicateCandidate(
        listing_id=LISTING_ID_B,
        status=ListingStatus.PUBLISHED,
        identity=listing.duplicate_identity,
    )
    cand_c = ActiveDuplicateCandidate(
        listing_id=LISTING_ID_C,
        status=ListingStatus.AUTO_APPROVED,
        identity=listing.duplicate_identity,
    )

    first = evaluate_r3_duplicate(listing, DuplicateCheckResult.completed([cand_c, cand_b]))
    second = evaluate_r3_duplicate(listing, DuplicateCheckResult.completed([cand_b, cand_c]))

    assert first == second
    assert first is not None
    assert first.detail == {
        "duplicate_listing_id": str(LISTING_ID_B),
        "duplicate_status": "published",
    }


def test_r3_rejects_unavailable_or_missing_duplicate_check() -> None:
    listing = _make_listing()

    with pytest.raises(DuplicateCheckUnavailableError):
        evaluate_r3_duplicate(listing, DuplicateCheckResult.unavailable())

    with pytest.raises(DuplicateCheckUnavailableError):
        evaluate_r3_duplicate(listing, None)  # type: ignore[arg-type]

    assert evaluate_r3_duplicate(listing, DuplicateCheckResult.no_match()) is None


# ---------------------------------------------------------------------------
# R4 and R5 — Trusted seller fast-track & unverified seller escalation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("trust_score", "verified", "expect_r4"),
    [
        (79, True, False),
        (80, True, True),
        (81, True, True),
        (80, False, True),
        (88, False, True),
        (0, False, False),
        (100, True, True),
    ],
)
def test_r4_trust_score_boundaries(
    trust_score: int,
    verified: bool,
    expect_r4: bool,
) -> None:
    listing = _make_listing(seller_id="s-custom")
    seller = _make_seller(seller_id="s-custom", trust_score=trust_score, verified=verified)
    reason = evaluate_r4_trusted_seller(listing, seller)

    if not expect_r4:
        assert reason is None
    else:
        assert reason is not None
        assert reason.rule_id == "R4"
        assert reason.detail == {
            "seller_id": "s-custom",
            "trust_score": trust_score,
            "threshold": TRUSTED_SELLER_THRESHOLD,
            "bypassed_rules": ["R2", "R5"],
        }


def test_r4_and_r5_reject_missing_mismatched_or_invalid_seller_facts() -> None:
    listing = _make_listing(seller_id="s-1002")

    for rule_fn in (evaluate_r4_trusted_seller, evaluate_r5_unverified_seller):
        with pytest.raises(ModerationFactError):
            rule_fn(listing, None)  # type: ignore[arg-type]
        with pytest.raises(ModerationFactError):
            rule_fn(listing, _make_seller(seller_id="s-1001", trust_score=92, verified=True))

    for bad_score in (-1, 101, True, False):
        with pytest.raises(SeedValidationError):
            _make_seller(
                seller_id="s-1002",
                trust_score=bad_score,  # type: ignore[arg-type]
                verified=True,
            )


def test_r4_trusted_seller_scenarios_with_seed_sellers(
    seed_keywords: tuple[BannedKeyword, ...],
    seed_sellers_by_id: dict[str, Seller],
    seed_categories_by_id: dict[str, Category],
) -> None:
    phones = seed_categories_by_id["c-phones"]

    # Trusted verified (s-1006, trust_score=80) with price anomaly -> R4 approves
    res_verified = evaluate_automated_moderation(
        listing=_make_listing(seller_id="s-1006", price_vnd=50_000_000),
        seller=seed_sellers_by_id["s-1006"],
        category=phones,
        banned_keywords=seed_keywords,
        duplicate_check=DuplicateCheckResult.no_match(),
    )
    assert res_verified.outcome is AutomatedOutcome.APPROVED
    assert [r.rule_id for r in res_verified.reasons] == ["R4"]

    # Trusted unverified (s-1005, trust_score=88, verified=False) with price anomaly -> R4 approves
    res_unverified = evaluate_automated_moderation(
        listing=_make_listing(seller_id="s-1005", price_vnd=100_000),
        seller=seed_sellers_by_id["s-1005"],
        category=phones,
        banned_keywords=seed_keywords,
        duplicate_check=DuplicateCheckResult.no_match(),
    )
    assert res_unverified.outcome is AutomatedOutcome.APPROVED
    assert [r.rule_id for r in res_unverified.reasons] == ["R4"]

    # Trusted seller with banned keyword -> R1 rejects
    res_banned = evaluate_automated_moderation(
        listing=_make_listing(seller_id="s-1001", title="Replica iPhone 15"),
        seller=seed_sellers_by_id["s-1001"],
        category=phones,
        banned_keywords=seed_keywords,
        duplicate_check=DuplicateCheckResult.no_match(),
    )
    assert res_banned.outcome is AutomatedOutcome.REJECTED
    assert [r.rule_id for r in res_banned.reasons] == ["R1"]

    # Trusted seller with active duplicate -> R3 rejects
    dup_listing = _make_listing(seller_id="s-1001")
    active_dup = ActiveDuplicateCandidate(
        listing_id=LISTING_ID_B,
        status=ListingStatus.PUBLISHED,
        identity=dup_listing.duplicate_identity,
    )
    res_dup = evaluate_automated_moderation(
        listing=dup_listing,
        seller=seed_sellers_by_id["s-1001"],
        category=phones,
        banned_keywords=seed_keywords,
        duplicate_check=DuplicateCheckResult.completed([active_dup]),
    )
    assert res_dup.outcome is AutomatedOutcome.REJECTED
    assert [r.rule_id for r in res_dup.reasons] == ["R3"]


def test_r5_and_combined_r2_r5_escalation(
    seed_keywords: tuple[BannedKeyword, ...],
    seed_sellers_by_id: dict[str, Seller],
    seed_categories_by_id: dict[str, Category],
) -> None:
    phones = seed_categories_by_id["c-phones"]
    untrusted_unverified = seed_sellers_by_id["s-1004"]  # trust_score=70, verified=False

    res_r5 = evaluate_automated_moderation(
        listing=_make_listing(seller_id=untrusted_unverified.id, price_vnd=6_000_000),
        seller=untrusted_unverified,
        category=phones,
        banned_keywords=seed_keywords,
        duplicate_check=DuplicateCheckResult.no_match(),
    )
    assert res_r5.outcome is AutomatedOutcome.ESCALATED
    assert [r.rule_id for r in res_r5.reasons] == ["R5"]
    assert res_r5.reasons[0].detail == {"seller_id": "s-1004", "verified": False}

    res_both = evaluate_automated_moderation(
        listing=_make_listing(seller_id=untrusted_unverified.id, price_vnd=25_000_000),
        seller=untrusted_unverified,
        category=phones,
        banned_keywords=seed_keywords,
        duplicate_check=DuplicateCheckResult.no_match(),
    )
    assert res_both.outcome is AutomatedOutcome.ESCALATED
    assert [r.rule_id for r in res_both.reasons] == ["R2", "R5"]
    assert res_both.reasons[0].detail == {
        "category_id": "c-phones",
        "price_vnd": 25_000_000,
        "median_price_vnd": 6_000_000,
        "direction": "above_upper_bound",
    }
    assert res_both.reasons[1].detail == {"seller_id": "s-1004", "verified": False}


# ---------------------------------------------------------------------------
# Rule orchestration: 7-row decision matrix, all 32 boolean combinations,
# short-circuiting, staged interface, and public schema compatibility
# ---------------------------------------------------------------------------


def _expected_matrix_outcome(
    r1: bool,
    r2: bool,
    r3: bool,
    r4: bool,
    r5: bool,
) -> tuple[AutomatedOutcome, tuple[str, ...]]:
    """Reference specification of the 7-row business decision matrix."""
    if r1:
        return AutomatedOutcome.REJECTED, ("R1",)
    if r3:
        return AutomatedOutcome.REJECTED, ("R3",)
    if r4:
        return AutomatedOutcome.APPROVED, ("R4",)
    if r2 and r5:
        return AutomatedOutcome.ESCALATED, ("R2", "R5")
    if r2:
        return AutomatedOutcome.ESCALATED, ("R2",)
    if r5:
        return AutomatedOutcome.ESCALATED, ("R5",)
    return AutomatedOutcome.APPROVED, ("DEFAULT",)


@pytest.mark.parametrize(
    ("r1", "r2", "r3", "r4", "r5"),
    list(itertools.product([False, True], repeat=5)),
    ids=lambda combo: "".join("1" if flag else "0" for flag in combo)
    if isinstance(combo, tuple)
    else str(combo),
)
def test_orchestration_all_32_boolean_combinations_and_short_circuit_precedence(
    seed_keywords: tuple[BannedKeyword, ...],
    r1: bool,
    r2: bool,
    r3: bool,
    r4: bool,
    r5: bool,
) -> None:
    listing = _make_listing(
        seller_id="s-matrix",
        title="Selling fake phone" if r1 else "Clean iPhone 15",
        description="Original box included",
        price_vnd=20_000_000 if r2 else 6_000_000,
    )
    seller = _make_seller(seller_id="s-matrix", trust_score=85 if r4 else 79, verified=not r5)
    category = _make_category(category_id="c-phones", median_price_vnd=6_000_000)

    lookup_calls: list[DuplicateIdentity] = []

    def duplicate_lookup(identity: DuplicateIdentity) -> DuplicateCheckResult:
        lookup_calls.append(identity)
        if r3:
            return DuplicateCheckResult.completed(
                [
                    ActiveDuplicateCandidate(
                        listing_id=LISTING_ID_B,
                        status=ListingStatus.PUBLISHED,
                        identity=identity,
                    )
                ]
            )
        return DuplicateCheckResult.no_match()

    result = evaluate_automated_moderation(
        listing=listing,
        seller=seller,
        category=category,
        banned_keywords=seed_keywords,
        duplicate_check=duplicate_lookup,
    )

    expected_outcome, expected_rule_ids = _expected_matrix_outcome(r1, r2, r3, r4, r5)
    assert result.outcome is expected_outcome
    assert tuple(reason.rule_id for reason in result.reasons) == expected_rule_ids
    assert len(lookup_calls) == (0 if r1 else 1)

    decision_response = DecisionResponse(
        outcome=result.outcome,
        reasons=[ReasonResponse.model_validate(item) for item in result.reasons_as_dicts()],
    )
    serialized = decision_response.model_dump()
    assert serialized["outcome"] == expected_outcome
    assert tuple(item["rule_id"] for item in serialized["reasons"]) == expected_rule_ids
    if expected_rule_ids == ("DEFAULT",):
        assert "detail" not in serialized["reasons"][0]
    else:
        assert all("detail" in item for item in serialized["reasons"])


def test_short_circuit_does_not_execute_bypassed_rules_after_r1_r3_or_r4(
    monkeypatch: pytest.MonkeyPatch,
    seed_keywords: tuple[BannedKeyword, ...],
) -> None:
    category = _make_category(category_id="c-phones", median_price_vnd=6_000_000)
    calls: list[str] = []

    for rule_name, attr_name in (
        ("R3", "evaluate_r3_duplicate"),
        ("R4", "evaluate_r4_trusted_seller"),
        ("R2", "evaluate_r2_price_anomaly"),
        ("R5", "evaluate_r5_unverified_seller"),
    ):
        original = getattr(moderation_module, attr_name)

        def _make_spy(name: str, fn: Any) -> Any:
            def _spy(*args: Any, **kwargs: Any) -> ModerationReason | None:
                calls.append(name)
                return fn(*args, **kwargs)

            return _spy

        monkeypatch.setattr(moderation_module, attr_name, _make_spy(rule_name, original))

    # 1. R1 rejection skips duplicate lookup and R3/R4/R2/R5 (even when lookup is unavailable)
    r1_result = evaluate_automated_moderation(
        listing=_make_listing(title="fake phone", price_vnd=50_000_000),
        seller=_make_seller(seller_id="s-1002", trust_score=95, verified=False),
        category=category,
        banned_keywords=seed_keywords,
        duplicate_check=DuplicateCheckResult.unavailable(),
    )
    assert r1_result.outcome is AutomatedOutcome.REJECTED
    assert calls == []

    # 2. R3 rejection skips R4/R2/R5
    r3_listing = _make_listing(title="clean phone", price_vnd=50_000_000)
    r3_result = evaluate_automated_moderation(
        listing=r3_listing,
        seller=_make_seller(seller_id="s-1002", trust_score=95, verified=False),
        category=category,
        banned_keywords=seed_keywords,
        duplicate_check=DuplicateCheckResult.completed(
            [
                ActiveDuplicateCandidate(
                    listing_id=LISTING_ID_B,
                    status=ListingStatus.AUTO_APPROVED,
                    identity=r3_listing.duplicate_identity,
                )
            ]
        ),
    )
    assert r3_result.outcome is AutomatedOutcome.REJECTED
    assert calls == ["R3"]

    # 3. R4 approval skips R2 and R5
    calls.clear()
    r4_result = evaluate_automated_moderation(
        listing=_make_listing(title="clean phone", price_vnd=50_000_000),
        seller=_make_seller(seller_id="s-1002", trust_score=80, verified=False),
        category=category,
        banned_keywords=seed_keywords,
        duplicate_check=DuplicateCheckResult.no_match(),
    )
    assert r4_result.outcome is AutomatedOutcome.APPROVED
    assert calls == ["R3", "R4"]


def test_staged_evaluation_for_m32_workflow(
    seed_keywords: tuple[BannedKeyword, ...],
) -> None:
    category = _make_category(category_id="c-phones", median_price_vnd=6_000_000)
    seller = _make_seller(seller_id="s-1002", trust_score=64, verified=True)

    stage1_rejected = evaluate_pre_duplicate_moderation(
        listing=_make_listing(title="counterfeit watch"),
        banned_keywords=seed_keywords,
    )
    assert stage1_rejected is not None
    assert stage1_rejected.outcome is AutomatedOutcome.REJECTED
    assert [r.rule_id for r in stage1_rejected.reasons] == ["R1"]

    clean_listing = _make_listing(title="iPhone 15 128GB", price_vnd=6_000_000)
    assert (
        evaluate_pre_duplicate_moderation(listing=clean_listing, banned_keywords=seed_keywords)
        is None
    )

    stage2_approved = evaluate_post_r1_moderation(
        listing=clean_listing,
        seller=seller,
        category=category,
        duplicate_check=DuplicateCheckResult.no_match(),
    )
    assert stage2_approved.outcome is AutomatedOutcome.APPROVED
    assert [r.rule_id for r in stage2_approved.reasons] == ["DEFAULT"]
    assert "no applicable rejection or escalation" in stage2_approved.reasons[0].message.lower()

    with pytest.raises(DuplicateCheckUnavailableError):
        evaluate_post_r1_moderation(
            listing=clean_listing,
            seller=seller,
            category=category,
            duplicate_check=DuplicateCheckResult.unavailable(),
        )


def test_result_invariants_and_response_projection() -> None:
    with pytest.raises(ModerationFactError):
        AutomatedModerationResult(
            outcome=AutomatedOutcome.APPROVED,
            reasons=(ModerationReason(rule_id="R2", message="price anomaly"),),
        )
    with pytest.raises(ModerationFactError):
        AutomatedModerationResult(
            outcome=AutomatedOutcome.ESCALATED,
            reasons=(
                ModerationReason(rule_id="R5", message="unverified"),
                ModerationReason(rule_id="R2", message="price anomaly"),
            ),
        )
    with pytest.raises(ModerationFactError):
        AutomatedModerationResult(
            outcome=AutomatedOutcome.REJECTED,
            reasons=(
                ModerationReason(rule_id="R1", message='Title contains "fake"'),
                ModerationReason(rule_id="R3", message="duplicate"),
            ),
        )

    listing_input = _make_listing(price_vnd=25_000_000)
    result = evaluate_post_r1_moderation(
        listing=listing_input,
        seller=_make_seller(seller_id="s-1002", trust_score=50, verified=False),
        category=_make_category(category_id="c-phones", median_price_vnd=6_000_000),
        duplicate_check=DuplicateCheckResult.no_match(),
    )
    assert isinstance(result.outcome, AutomatedOutcome)
    assert not isinstance(result.outcome, ListingStatus)

    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    view = ListingView(
        id=LISTING_ID_A,
        seller_id="s-1002",
        category_id="c-phones",
        title=listing_input.title,
        description=listing_input.description,
        price_vnd=listing_input.price_vnd,
        status=ListingStatus.NEEDS_HUMAN,
        created_at=now,
        automated_outcome=result.outcome,
        automated_reasons=result.reasons_as_dicts(),
        automated_decided_at=now,
        human_outcome=None,
        human_reasons=None,
        human_decided_at=None,
    )
    response = ListingResponse.from_record(view)
    assert response.status is ListingStatus.NEEDS_HUMAN
    assert response.decision is not None
    assert response.decision.outcome is AutomatedOutcome.ESCALATED
    assert [r.rule_id for r in response.decision.reasons] == ["R2", "R5"]
