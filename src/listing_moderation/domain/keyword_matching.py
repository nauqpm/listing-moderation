from __future__ import annotations

import re
import unicodedata
from collections.abc import Sequence
from dataclasses import dataclass
from functools import lru_cache

from listing_moderation.domain.reference_data import BannedKeyword

_VIETNAMESE_ALIASES: dict[str, tuple[str, ...]] = {
    "hang gia": ("hàng giả",),
    "hang nhai": ("hàng nhái",),
}
_FIELD_ORDER = ("title", "description")
_METHOD_ORDER = ("literal", "vietnamese_alias", "hyphen_obfuscation", "dotted_obfuscation")


@dataclass(frozen=True, slots=True)
class KeywordMatch:
    """Distinct original seed keyword match with matched fields and detection methods."""

    keyword: str
    matched_fields: tuple[str, ...]
    match_methods: tuple[str, ...]


def normalize_keyword_text(value: str) -> str:
    """Apply NFKC, casefolding, NFKC recomposition, and Unicode whitespace collapsing."""
    folded = unicodedata.normalize("NFKC", value).casefold()
    return " ".join(unicodedata.normalize("NFKC", folded).split())


@lru_cache(maxsize=256)
def _literal_pattern(phrase: str) -> re.Pattern[str]:
    joined = " ".join(re.escape(word) for word in phrase.split(" "))
    return re.compile(rf"(?<!\w){joined}(?!\w)", re.UNICODE)


@lru_cache(maxsize=256)
def _obfuscated_patterns(phrase: str, sep: str) -> tuple[re.Pattern[str], ...]:
    words = phrase.split(" ")
    esc = re.escape(sep)
    before, after = rf"(?<!\w)(?<!\w{esc})", rf"(?!{esc}\w)(?!\w)"
    patterns: list[re.Pattern[str]] = []

    if len(words) == 1:
        if len(words[0]) >= 2:
            spelled = esc.join(re.escape(ch) for ch in words[0])
            patterns.append(re.compile(rf"{before}{spelled}{after}", re.UNICODE))
        return tuple(patterns)

    joined = esc.join(re.escape(word) for word in words)
    boundary = (r"(?<!\w)", r"(?!\w)") if sep == "-" else (before, after)
    patterns.append(re.compile(rf"{boundary[0]}{joined}{boundary[1]}", re.UNICODE))

    if all(len(word) >= 2 for word in words):
        spelled = " ".join(esc.join(re.escape(ch) for ch in word) for word in words)
        patterns.append(re.compile(rf"{before}{spelled}{after}", re.UNICODE))
    return tuple(patterns)


def _match_phrase(normalized_text: str, phrase: str, *, is_alias: bool) -> set[str]:
    if not normalized_text:
        return set()
    methods: set[str] = set()
    if _literal_pattern(phrase).search(normalized_text) is not None:
        methods.add("vietnamese_alias" if is_alias else "literal")
    for sep, method in (("-", "hyphen_obfuscation"), (".", "dotted_obfuscation")):
        if any(p.search(normalized_text) is not None for p in _obfuscated_patterns(phrase, sep)):
            if is_alias:
                methods.add("vietnamese_alias")
            methods.add(method)
    return methods


def find_banned_keyword_matches(
    *, title: str, description: str, banned_keywords: Sequence[BannedKeyword]
) -> tuple[KeywordMatch, ...]:
    """Match banned keywords independently on title and description in deterministic order."""
    if banned_keywords is None or isinstance(banned_keywords, (str, bytes)):
        raise ValueError("banned_keywords must be a non-empty sequence of BannedKeyword.")

    ordered: list[tuple[str, BannedKeyword]] = []
    seen: set[str] = set()
    for keyword in banned_keywords:
        if not isinstance(keyword, BannedKeyword):
            raise ValueError("All banned_keywords items must be BannedKeyword instances.")
        canonical = normalize_keyword_text(keyword.term)
        if canonical in seen:
            raise ValueError(f"Duplicate banned keyword: '{keyword.term}'.")
        seen.add(canonical)
        ordered.append((canonical, keyword))
    if not ordered:
        raise ValueError("banned_keywords must not be empty.")
    ordered.sort(key=lambda item: (item[0], item[1].term))

    fields = {
        "title": normalize_keyword_text(title),
        "description": normalize_keyword_text(description),
    }
    matches: list[KeywordMatch] = []
    for canonical, keyword in ordered:
        aliases = _VIETNAMESE_ALIASES.get(canonical, ())
        matched_fields: set[str] = set()
        matched_methods: set[str] = set()
        for field_name in _FIELD_ORDER:
            text = fields[field_name]
            methods = _match_phrase(text, canonical, is_alias=False)
            for alias in aliases:
                methods |= _match_phrase(text, normalize_keyword_text(alias), is_alias=True)
            if methods:
                matched_fields.add(field_name)
                matched_methods |= methods
        if matched_fields:
            matches.append(
                KeywordMatch(
                    keyword=keyword.term,
                    matched_fields=tuple(f for f in _FIELD_ORDER if f in matched_fields),
                    match_methods=tuple(m for m in _METHOD_ORDER if m in matched_methods),
                )
            )
    return tuple(matches)
