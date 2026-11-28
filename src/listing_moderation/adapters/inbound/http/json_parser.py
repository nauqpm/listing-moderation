import re
from dataclasses import dataclass
from enum import IntEnum

from listing_moderation.adapters.inbound.http.errors import (
    InvalidRequestError,
    PayloadTooLargeError,
)

MAX_BODY_BYTES = 1024 * 1024  # 1 MiB
MAX_JSON_DEPTH = 64

_WHITESPACE_RE = re.compile(r"[ \t\r\n]*")
_STRING_CHUNK_RE = re.compile(r'[^"\\\x00-\x1f\ud800-\udfff]*')
_NUMBER_RE = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?")
_HEX4_RE = re.compile(r"[0-9a-fA-F]{4}")

_SIMPLE_ESCAPES: dict[str, str] = {
    '"': '"',
    "\\": "\\",
    "/": "/",
    "b": "\b",
    "f": "\f",
    "n": "\n",
    "r": "\r",
    "t": "\t",
}


class JsonParseError(InvalidRequestError):
    """Raised when strict RFC 8259 JSON decoding or validation fails."""

    default_message = "Malformed JSON request body."


@dataclass(frozen=True, slots=True)
class JsonNumber:
    """Lossless representation of a validated RFC 8259 JSON number literal."""

    raw: str

    @property
    def is_lexical_integer(self) -> bool:
        """True iff the original JSON token has no fractional or exponent part."""
        return "." not in self.raw and "e" not in self.raw and "E" not in self.raw


type JsonPrimitive = str | bool | None | JsonNumber
type JsonValue = JsonPrimitive | list[JsonValue] | dict[str, JsonValue]


@dataclass(frozen=True, slots=True)
class ParsedJsonObject:
    """Validated top-level JSON object paired with its original UTF-8 text."""

    raw_text: str
    data: dict[str, JsonValue]


class _FrameKind(IntEnum):
    OBJECT = 1
    ARRAY = 2


class _FrameState(IntEnum):
    EXPECT_KEY_OR_END = 1
    EXPECT_KEY = 2
    EXPECT_VALUE_OR_END = 3
    EXPECT_VALUE = 4
    EXPECT_COMMA_OR_END = 5


@dataclass(slots=True)
class _ContainerFrame:
    kind: _FrameKind
    container: dict[str, JsonValue] | list[JsonValue]
    state: _FrameState


def _skip_ws(text: str, pos: int) -> int:
    match = _WHITESPACE_RE.match(text, pos)
    assert match is not None
    return match.end()


def _scan_string(text: str, pos: int) -> tuple[str, int]:
    """Scan a strict RFC 8259 JSON string starting at the opening quote."""
    length = len(text)
    if pos >= length or text[pos] != '"':
        raise JsonParseError("Expected JSON string.")
    pos += 1
    parts: list[str] = []

    while pos < length:
        chunk_match = _STRING_CHUNK_RE.match(text, pos)
        assert chunk_match is not None
        if chunk_match.end() > pos:
            parts.append(chunk_match.group(0))
            pos = chunk_match.end()

        if pos >= length:
            raise JsonParseError("Unterminated JSON string.")

        ch = text[pos]
        if ch == '"':
            return ("".join(parts), pos + 1)

        if ch == "\\":
            pos += 1
            if pos >= length:
                raise JsonParseError("Unterminated escape sequence in JSON string.")
            esc = text[pos]
            simple = _SIMPLE_ESCAPES.get(esc)
            if simple is not None:
                parts.append(simple)
                pos += 1
                continue
            if esc == "u":
                hex_start = pos + 1
                hex_end = hex_start + 4
                if hex_end > length or _HEX4_RE.fullmatch(text[hex_start:hex_end]) is None:
                    raise JsonParseError("Invalid Unicode escape sequence in JSON string.")
                code_unit = int(text[hex_start:hex_end], 16)
                pos = hex_end
                if code_unit == 0:
                    raise JsonParseError("JSON strings must not contain NUL characters.")
                if 0xD800 <= code_unit <= 0xDBFF:
                    # High surrogate must be paired with an immediately following low surrogate.
                    if (
                        pos + 6 > length
                        or text[pos : pos + 2] != "\\u"
                        or _HEX4_RE.fullmatch(text[pos + 2 : pos + 6]) is None
                    ):
                        raise JsonParseError(
                            "JSON strings must not contain unpaired Unicode surrogates."
                        )
                    low_unit = int(text[pos + 2 : pos + 6], 16)
                    if not (0xDC00 <= low_unit <= 0xDFFF):
                        raise JsonParseError(
                            "JSON strings must not contain unpaired Unicode surrogates."
                        )
                    code_point = 0x10000 + ((code_unit - 0xD800) << 10) + (low_unit - 0xDC00)
                    parts.append(chr(code_point))
                    pos += 6
                elif 0xDC00 <= code_unit <= 0xDFFF:
                    raise JsonParseError(
                        "JSON strings must not contain unpaired Unicode surrogates."
                    )
                else:
                    parts.append(chr(code_unit))
                continue
            raise JsonParseError("Invalid escape sequence in JSON string.")

        code = ord(ch)
        if code == 0:
            raise JsonParseError("JSON strings must not contain NUL characters.")
        if code < 0x20:
            raise JsonParseError("JSON strings must not contain unescaped control characters.")
        if 0xD800 <= code <= 0xDFFF:
            raise JsonParseError("JSON strings must not contain unpaired Unicode surrogates.")
        raise JsonParseError("Invalid character in JSON string.")

    raise JsonParseError("Unterminated JSON string.")


def _scan_primitive(text: str, pos: int) -> tuple[JsonPrimitive, int]:
    """Scan a JSON string, number, boolean, or null literal."""
    if pos >= len(text):
        raise JsonParseError("Unexpected end of JSON input.")

    ch = text[pos]
    if ch == '"':
        return _scan_string(text, pos)

    if ch == "t":
        if text.startswith("true", pos):
            return (True, pos + 4)
        raise JsonParseError("Malformed JSON literal.")

    if ch == "f":
        if text.startswith("false", pos):
            return (False, pos + 5)
        raise JsonParseError("Malformed JSON literal.")

    if ch == "n":
        if text.startswith("null", pos):
            return (None, pos + 4)
        raise JsonParseError("Malformed JSON literal.")

    if ch == "-" or ("0" <= ch <= "9"):
        num_match = _NUMBER_RE.match(text, pos)
        if num_match is None:
            raise JsonParseError("Malformed JSON number.")
        return (JsonNumber(raw=num_match.group(0)), num_match.end())

    raise JsonParseError("Unexpected token in JSON body.")


def parse_strict_json_text(
    text: str,
    *,
    max_depth: int = MAX_JSON_DEPTH,
) -> ParsedJsonObject:
    """Parse a strict RFC 8259 top-level JSON object iteratively without float conversion."""
    if max_depth < 1:
        raise ValueError("max_depth must be at least 1")

    length = len(text)
    pos = _skip_ws(text, 0)
    if pos >= length:
        raise JsonParseError("Request body must not be empty.")
    if text[pos] != "{":
        raise JsonParseError("Request body must be a JSON object.")

    root: dict[str, JsonValue] = {}
    stack: list[_ContainerFrame] = [
        _ContainerFrame(
            kind=_FrameKind.OBJECT,
            container=root,
            state=_FrameState.EXPECT_KEY_OR_END,
        )
    ]
    pos += 1

    while stack:
        pos = _skip_ws(text, pos)
        if pos >= length:
            raise JsonParseError("Unexpected end of JSON input.")

        frame = stack[-1]
        ch = text[pos]

        if frame.kind is _FrameKind.OBJECT:
            assert isinstance(frame.container, dict)
            if frame.state is _FrameState.EXPECT_KEY_OR_END and ch == "}":
                stack.pop()
                pos += 1
                continue

            if frame.state in (_FrameState.EXPECT_KEY_OR_END, _FrameState.EXPECT_KEY):
                if ch != '"':
                    raise JsonParseError("JSON object keys must be strings.")
                key, pos = _scan_string(text, pos)
                if key in frame.container:
                    raise JsonParseError("Request body contains duplicate JSON object keys.")
                pos = _skip_ws(text, pos)
                if pos >= length or text[pos] != ":":
                    raise JsonParseError("Expected ':' after JSON object key.")
                pos = _skip_ws(text, pos + 1)
                if pos >= length:
                    raise JsonParseError("Unexpected end of JSON input.")

                val_ch = text[pos]
                if val_ch == "{":
                    if len(stack) >= max_depth:
                        raise JsonParseError("Request body exceeds maximum JSON nesting depth.")
                    child_obj: dict[str, JsonValue] = {}
                    frame.container[key] = child_obj
                    frame.state = _FrameState.EXPECT_COMMA_OR_END
                    stack.append(
                        _ContainerFrame(
                            kind=_FrameKind.OBJECT,
                            container=child_obj,
                            state=_FrameState.EXPECT_KEY_OR_END,
                        )
                    )
                    pos += 1
                    continue

                if val_ch == "[":
                    if len(stack) >= max_depth:
                        raise JsonParseError("Request body exceeds maximum JSON nesting depth.")
                    child_arr: list[JsonValue] = []
                    frame.container[key] = child_arr
                    frame.state = _FrameState.EXPECT_COMMA_OR_END
                    stack.append(
                        _ContainerFrame(
                            kind=_FrameKind.ARRAY,
                            container=child_arr,
                            state=_FrameState.EXPECT_VALUE_OR_END,
                        )
                    )
                    pos += 1
                    continue

                value, pos = _scan_primitive(text, pos)
                frame.container[key] = value
                frame.state = _FrameState.EXPECT_COMMA_OR_END
                continue

            if frame.state is _FrameState.EXPECT_COMMA_OR_END:
                if ch == ",":
                    frame.state = _FrameState.EXPECT_KEY
                    pos += 1
                    continue
                if ch == "}":
                    stack.pop()
                    pos += 1
                    continue
                raise JsonParseError("Expected ',' or '}' in JSON object.")

        else:
            assert isinstance(frame.container, list)
            if frame.state is _FrameState.EXPECT_VALUE_OR_END and ch == "]":
                stack.pop()
                pos += 1
                continue

            if frame.state in (_FrameState.EXPECT_VALUE_OR_END, _FrameState.EXPECT_VALUE):
                if ch == "{":
                    if len(stack) >= max_depth:
                        raise JsonParseError("Request body exceeds maximum JSON nesting depth.")
                    child_obj = {}
                    frame.container.append(child_obj)
                    frame.state = _FrameState.EXPECT_COMMA_OR_END
                    stack.append(
                        _ContainerFrame(
                            kind=_FrameKind.OBJECT,
                            container=child_obj,
                            state=_FrameState.EXPECT_KEY_OR_END,
                        )
                    )
                    pos += 1
                    continue

                if ch == "[":
                    if len(stack) >= max_depth:
                        raise JsonParseError("Request body exceeds maximum JSON nesting depth.")
                    child_arr = []
                    frame.container.append(child_arr)
                    frame.state = _FrameState.EXPECT_COMMA_OR_END
                    stack.append(
                        _ContainerFrame(
                            kind=_FrameKind.ARRAY,
                            container=child_arr,
                            state=_FrameState.EXPECT_VALUE_OR_END,
                        )
                    )
                    pos += 1
                    continue

                value, pos = _scan_primitive(text, pos)
                frame.container.append(value)
                frame.state = _FrameState.EXPECT_COMMA_OR_END
                continue

            if frame.state is _FrameState.EXPECT_COMMA_OR_END:
                if ch == ",":
                    frame.state = _FrameState.EXPECT_VALUE
                    pos += 1
                    continue
                if ch == "]":
                    stack.pop()
                    pos += 1
                    continue
                raise JsonParseError("Expected ',' or ']' in JSON array.")

    pos = _skip_ws(text, pos)
    if pos != length:
        raise JsonParseError("Unexpected trailing data after JSON object.")

    return ParsedJsonObject(raw_text=text, data=root)


def parse_strict_json_bytes(
    raw_bytes: bytes,
    *,
    max_bytes: int = MAX_BODY_BYTES,
    max_depth: int = MAX_JSON_DEPTH,
) -> ParsedJsonObject:
    """Enforce body size and strict UTF-8 decoding before parsing a JSON object."""
    if len(raw_bytes) > max_bytes:
        raise PayloadTooLargeError()
    try:
        text = raw_bytes.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise JsonParseError("Request body must be valid UTF-8.") from exc
    return parse_strict_json_text(text, max_depth=max_depth)
