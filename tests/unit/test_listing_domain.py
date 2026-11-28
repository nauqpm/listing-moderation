import unicodedata
from dataclasses import replace
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from listing_moderation.domain.listings import (
    ACTIVE_LISTING_STATUSES,
    AutomatedOutcome,
    DuplicateIdentity,
    HumanOutcome,
    ListingRecord,
    ListingStatus,
    normalize_duplicate_text,
)

pytestmark = pytest.mark.unit


def test_normalize_duplicate_text_nfc_lowercase_and_whitespace() -> None:
    nfd_vietnamese = "Đie\u0302\u0323n   thoa\u0323i\t\niPhone\u00a015\u3000Pro!  "
    nfc_vietnamese = "  điện thoại iphone 15 pro!"

    normalized = normalize_duplicate_text(nfd_vietnamese)

    assert normalized == "điện thoại iphone 15 pro!"
    assert normalized == normalize_duplicate_text(nfc_vietnamese)
    assert unicodedata.is_normalized("NFC", normalized)
    # Idempotency check
    assert normalize_duplicate_text(normalized) == normalized


def test_normalize_duplicate_text_preserves_accents_and_punctuation() -> None:
    accented = normalize_duplicate_text("Hàng mới, 99% — zin!")
    unaccented = normalize_duplicate_text("Hang moi, 99% — zin!")
    without_punct = normalize_duplicate_text("Hàng mới 99 zin")

    assert accented == "hàng mới, 99% — zin!"
    assert accented != unaccented
    assert accented != without_punct


def test_normalize_duplicate_text_excludes_nfkc_and_casefolding() -> None:
    # Fullwidth ASCII and compatibility ligatures must NOT be NFKC-folded.
    assert normalize_duplicate_text("ｉＰｈｏｎｅ １５") == "ｉｐｈｏｎｅ １５"
    assert normalize_duplicate_text("ｉＰｈｏｎｅ １５") != "iphone 15"
    assert normalize_duplicate_text("ﬁle 2²") == "ﬁle 2²"
    assert normalize_duplicate_text("ﬁle 2²") != "file 22"

    # Unicode .lower() keeps ß (unlike .casefold() which turns ß into ss).
    assert normalize_duplicate_text("Straße") == "straße"
    assert normalize_duplicate_text("Straße") != "strasse"


def test_normalize_duplicate_text_applies_second_nfc_after_lowercase() -> None:
    # Capital I with dot above (U+0130) lowers to 'i' + U+0307; verify NFC result.
    lowered_nfc = normalize_duplicate_text("\u0130stanbul")
    assert unicodedata.is_normalized("NFC", lowered_nfc)
    assert lowered_nfc == unicodedata.normalize("NFC", "\u0130".lower() + "stanbul")


def test_normalize_duplicate_text_handles_empty_and_whitespace_only() -> None:
    assert normalize_duplicate_text("") == ""
    assert normalize_duplicate_text("   \t\r\n\u00a0\u2003\u3000  ") == ""


def test_duplicate_identity_matches_normalized_variants_and_exact_keys() -> None:
    first = DuplicateIdentity.from_listing_content(
        seller_id="s-1001",
        category_id="c-phones",
        price_vnd=6_000_000,
        title="  Đie\u0302\u0323n   Thoa\u0323i  ",
        description="Máy\tđẹp\n99%",
    )
    equivalent = DuplicateIdentity.from_listing_content(
        seller_id="s-1001",
        category_id="c-phones",
        price_vnd=6_000_000,
        title="điện thoại",
        description="máy đẹp 99%",
    )
    different_price = DuplicateIdentity.from_listing_content(
        seller_id="s-1001",
        category_id="c-phones",
        price_vnd=6_000_001,
        title="điện thoại",
        description="máy đẹp 99%",
    )

    assert first == equivalent
    assert first != different_price


def test_active_listing_statuses_contain_only_auto_approved_and_published() -> None:
    expected = frozenset({ListingStatus.AUTO_APPROVED, ListingStatus.PUBLISHED})
    assert expected == ACTIVE_LISTING_STATUSES


def test_listing_record_derives_current_decision_from_human_then_automated() -> None:
    t0 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 1, 1, 0, 1, 0, tzinfo=UTC)
    t2 = datetime(2026, 1, 1, 0, 2, 0, tzinfo=UTC)

    pending = ListingRecord(
        id=uuid4(),
        seller_id="s-1001",
        category_id="c-phones",
        title="iPhone 15",
        description="New",
        price_vnd=6_000_000,
        status=ListingStatus.PENDING,
        created_at=t0,
        idempotency_key=None,
        submission_payload=None,
        normalized_title="iphone 15",
        normalized_description="new",
        automated_outcome=None,
        automated_reasons=None,
        automated_decided_at=None,
        human_outcome=None,
        human_reasons=None,
        human_decided_at=None,
        published_at=None,
        expired_at=None,
        failure_count=0,
        next_attempt_at=None,
        last_error_code=None,
        last_failed_at=None,
        processing_blocked_at=None,
        retry_generation=0,
    )
    assert pending.current_outcome is None
    assert pending.current_reasons is None
    assert pending.current_decided_at is None

    auto_reasons = [{"rule_id": "R5", "message": "Unverified seller"}]
    escalated = replace(
        pending,
        status=ListingStatus.NEEDS_HUMAN,
        automated_outcome=AutomatedOutcome.ESCALATED,
        automated_reasons=auto_reasons,
        automated_decided_at=t1,
    )
    assert escalated.current_outcome == AutomatedOutcome.ESCALATED
    assert escalated.current_reasons == auto_reasons
    assert escalated.current_decided_at == t1

    human_reasons = [
        {
            "rule_id": "HUMAN",
            "message": "Approved by moderator",
            "detail": {"moderator_id": "mod-1", "note": "verified receipt"},
        }
    ]
    human_approved = replace(
        escalated,
        status=ListingStatus.PUBLISHED,
        human_outcome=HumanOutcome.APPROVED,
        human_reasons=human_reasons,
        human_decided_at=t2,
        published_at=t2,
    )
    assert human_approved.current_outcome == HumanOutcome.APPROVED
    assert human_approved.current_reasons == human_reasons
    assert human_approved.current_decided_at == t2
    # Automated phase remains preserved alongside human phase.
    assert human_approved.automated_outcome == AutomatedOutcome.ESCALATED
    assert human_approved.automated_reasons == auto_reasons
    assert human_approved.automated_decided_at == t1
