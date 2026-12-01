import sys

import pytest

from src.core.token_amount import (
    TokenAmountAll,
    format_token_amount,
    parse_token_amount,
    resolve_token_amount,
    token_amount_from_storage,
    token_amount_to_storage,
)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("1e10", 10**10), ("1.5e5", 150_000), ("1.5e1", 15), ("1e0", 1)],
)
def test_parse_exact_scientific_whole_tokens(raw, expected):
    assert parse_token_amount(raw) == expected


@pytest.mark.parametrize("raw", ["0", "-1", "1.5", "1e-1", "NaN", "Infinity", "not-a-number"])
def test_reject_invalid_token_amounts(raw):
    with pytest.raises(ValueError):
        parse_token_amount(raw)


def test_parse_all_only_when_enabled():
    assert parse_token_amount("all", allow_all=True) is TokenAmountAll.ALL
    with pytest.raises(ValueError):
        parse_token_amount("all")


def test_resolve_all_requires_positive_available_amount():
    assert resolve_token_amount(TokenAmountAll.ALL, all_amount=25) == 25
    with pytest.raises(ValueError):
        resolve_token_amount(TokenAmountAll.ALL)
    with pytest.raises(ValueError):
        resolve_token_amount(TokenAmountAll.ALL, all_amount=0)


def test_round_trip_five_thousand_digit_token_without_changing_python_guard():
    raw = "9" * 5_000
    guard_before = sys.get_int_max_str_digits()

    value = parse_token_amount(raw)

    assert token_amount_from_storage(raw) == value
    assert token_amount_to_storage(value) == raw
    assert token_amount_to_storage(-value) == f"-{raw}"
    assert sys.get_int_max_str_digits() == guard_before


def test_format_token_amount_at_one_billion_threshold():
    assert format_token_amount(999_999_999) == "999999999"
    assert format_token_amount(1_000_000_000) == "1e9"
    assert format_token_amount(1_234_567_890) == "1.23456789e9"
    assert format_token_amount(12_300_000_000) == "1.23e10"
    assert format_token_amount(-1_000_000_000) == "-1e9"


def test_format_extremely_large_token_to_three_significant_digits():
    value = parse_token_amount("9" * 5_000)

    assert format_token_amount(value) == "1.00e5000"
    assert len(format_token_amount(value)) < 4_096
